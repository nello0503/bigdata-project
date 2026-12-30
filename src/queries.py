"""Pipeline step: analytics queries Q1-Q5 on the processed data.

Input:  data/processed/istdaten/        (cleaned data with delay columns)
        data/processed/service_points/  (reference table: country and canton of each stop)
Output: data/results/<query>/           (one small Parquet table per query)
Usage:  python src/queries.py
"""
import time
from pyspark.sql import SparkSession, Window, functions as F

PROCESSED = "data/processed/istdaten"
SERVICE_POINTS = "data/processed/service_points"   # Q3
RESULTS = "data/results"

RUN = ["q3"]                                    # queries to run (e.g. ["q1", "q2"])

Q1_EXCLUDED_MODES = ["ZAHNRADBAHN", "SCHIFF"]   # low volume and low REAL coverage
Q1_MIN_ARRIVALS = 50                            # minimum arrivals per stop
Q1_TOP_N = 5                                    # stops per transport mode

spark = (SparkSession.builder.appName("queries")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()


def save(df, name):
    """Save a query result as a single small Parquet file in data/results/<name>/."""
    path = f"{RESULTS}/{name}"
    df.coalesce(1).write.mode("overwrite").parquet(path)
    print(f"Saved {df.count():,} rows -> {path}")


# Common base: valid arrivals (measured delay, stop not cancelled, not a pass-through)
data = spark.read.parquet(PROCESSED)
arrivals = data.filter(
    F.col("arr_delay_min").isNotNull()
    & ~F.col("is_cancelled")
    & ~F.col("is_pass_through")
).cache()
train_arrivals = arrivals.filter(F.col("transport_mode") == "ZUG")

print(f"Valid arrivals: {arrivals.count():,} · valid train arrivals: {train_arrivals.count():,}")


def q1():
    """Q1 - Top stops by average arrival delay, for each transport mode."""
    # 1. Aggregate: one row per transport mode and stop
    per_stop = (arrivals
                .filter(~F.col("transport_mode").isin(Q1_EXCLUDED_MODES))
                .groupBy("transport_mode", "stop_id")
                .agg(F.first("stop_name").alias("stop_name"),
                     F.count("*").alias("arrivals"),
                     F.round(F.avg("arr_delay_min"), 2).alias("avg_delay_min"),
                     F.round(100 * F.avg(F.col("is_punctual").cast("int")), 1).alias("punctual_pct")))

    # 2. Keep only stops with enough arrivals
    eligible = per_stop.filter(F.col("arrivals") >= Q1_MIN_ARRIVALS)

    # 3. Rank stops inside each transport mode (window function) and keep the top N
    w = Window.partitionBy("transport_mode").orderBy(F.desc("avg_delay_min"))
    top = (eligible
           .withColumn("rank", F.row_number().over(w))
           .filter(F.col("rank") <= Q1_TOP_N)
           .orderBy("transport_mode", "rank"))

    print("\nQ1 - result:")
    top.show(40, truncate=False)
    save(top, "q1_top_stops_by_mode")


def q2():
    """Q2 - Train operators: number of journeys, punctuality and cancellation rate."""
    # A journey is identified by operating day + journey_id (the same id runs every day)
    trains_all = data.filter(F.col("transport_mode") == "ZUG")   # includes cancelled stops

    # 1. Cancellations, per journey: any cancelled stop / all stops cancelled
    per_journey = (trains_all
                   .groupBy("operator", "operating_day", "journey_id")
                   .agg(F.max(F.col("is_cancelled").cast("int")).alias("any_cancelled"),
                        F.min(F.col("is_cancelled").cast("int")).alias("all_cancelled")))
    cancellations = (per_journey
                     .groupBy("operator")
                     .agg(F.count("*").alias("journeys"),
                          F.round(100 * F.avg("any_cancelled"), 2).alias("cancelled_pct"),
                          F.round(100 * F.avg("all_cancelled"), 2).alias("fully_cancelled_pct")))

    # 2. Punctuality, on valid train arrivals
    punctuality = (train_arrivals
                   .groupBy("operator")
                   .agg(F.first("operator_name").alias("operator_name"),
                        F.count("*").alias("arrivals"),
                        F.round(F.avg("arr_delay_min"), 2).alias("avg_delay_min"),
                        F.round(100 * F.avg(F.col("is_punctual").cast("int")), 1).alias("punctual_pct")))

    # 3. Join the two parts by operator, largest operators first
    result = (cancellations
              .join(punctuality, on="operator", how="left")
              .select("operator", "operator_name", "journeys", "arrivals",
                      "avg_delay_min", "punctual_pct", "cancelled_pct", "fully_cancelled_pct")
              .orderBy(F.desc("journeys")))

    # Check: journeys summed over operators = distinct train journeys in the data
    total_journeys = trains_all.select("operating_day", "journey_id").distinct().count()
    summed = result.agg(F.sum("journeys")).first()[0]
    print(f"\nQ2 - distinct train journeys: {total_journeys:,} · summed over operators: {summed:,}")
    print(f"Q2 - train operators: {result.count()}")

    print("Q2 - result (top 15 operators by journeys):")
    result.show(15, truncate=False)
    save(result, "q2_operators")


def q3():
    """Q3 - Train punctuality by canton (join with the service points reference table)."""
    ref = spark.read.parquet(SERVICE_POINTS).select("stop_id", "country", "canton", "canton_name")

    # 1. Add country and canton to each valid train arrival.
    #    Broadcast join: the reference table is small (2.2 MB), so Spark copies it to every
    #    node instead of redistributing the large table. Left join: no arrival is lost.
    located = train_arrivals.join(F.broadcast(ref), on="stop_id", how="left")

    # Checks: no duplicated rows, unmatched arrivals, join strategy chosen by Spark
    before, after = train_arrivals.count(), located.count()
    unmatched = located.filter(F.col("country").isNull()).count()
    plan = located._jdf.queryExecution().executedPlan().toString()
    strategy = "broadcast hash join" if "BroadcastHashJoin" in plan else "other (not broadcast)"
    print(f"\nQ3 - train arrivals before join: {before:,} · after: {after:,} · unmatched: {unmatched:,}")
    print(f"Q3 - join strategy: {strategy}")

    # 2. Aggregate: Swiss stations by canton, foreign stations in one row per country
    per_canton = (located
                  .groupBy("country", "canton", "canton_name")
                  .agg(F.countDistinct("stop_id").alias("stations"),
                       F.count("*").alias("arrivals"),
                       F.round(F.avg("arr_delay_min"), 2).alias("avg_delay_min"),
                       F.round(100 * F.avg(F.col("is_punctual").cast("int")), 1).alias("punctual_pct")))

    # 3. Swiss cantons first (most punctual first), then foreign rows
    result = per_canton.orderBy(F.col("country") != "CH", F.desc("punctual_pct"))

    summed = result.agg(F.sum("arrivals")).first()[0]
    print(f"Q3 - rows: {result.count()} · arrivals summed over rows: {summed:,}")
    print("Q3 - result:")
    result.show(40, truncate=False)
    save(result, "q3_cantons")


QUERIES = {"q1": q1, "q2": q2, "q3": q3}
for name in RUN:
    QUERIES[name]()

print(f"\nDone in {time.time() - t0:.1f} s")
spark.stop()
