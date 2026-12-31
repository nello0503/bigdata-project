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

RUN = ["q1", "q2", "q3", "q4", "q5"])

Q1_EXCLUDED_MODES = ["ZAHNRADBAHN", "SCHIFF"]   # low volume and low REAL coverage
Q1_MIN_ARRIVALS = 50                            # minimum arrivals per stop
Q1_TOP_N = 5                                    # stops per transport mode
Q4_PEAK_HOURS = [7, 8, 17, 18]                  # 7-9 and 17-19 (scheduled arrival hour)
Q5_MIN_JOURNEYS = 200                           # minimum measured journeys per service category
Q5_MIN_CHANGE = 1                               # minutes gained/recovered to count as a change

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
    """Q1 - Top stops by average arrival delay, for each transport mode (Swiss stops only)."""
    # 0. Country of each stop, from the service points list.
    #    Bus and tram stop_ids can have 9 digits (service point number + 2-digit platform):
    #    the join uses the first 7 digits, i.e. the service point number.
    ref = (spark.read.parquet(SERVICE_POINTS)
           .select(F.col("stop_id").alias("sp_number"), "official_name", "country"))
    located = (arrivals
               .filter(~F.col("transport_mode").isin(Q1_EXCLUDED_MODES))
               .withColumn("sp_number", F.substring("stop_id", 1, 7))
               .join(F.broadcast(ref), on="sp_number", how="left"))

    # Checks: join coverage and foreign arrivals per transport mode; name check on bus/tram
    print("\nQ1 - country check per transport mode:")
    (located.groupBy("transport_mode")
            .agg(F.count("*").alias("arrivals"),
                 F.round(100 * F.avg(F.col("country").isNotNull().cast("int")), 2).alias("matched_pct"),
                 F.sum((F.col("country").isNotNull() & (F.col("country") != "CH")).cast("int"))
                  .alias("foreign_arrivals"))
            .orderBy("transport_mode").show())
    print("Q1 - sample of matched bus/tram stops (name check):")
    (located.filter(F.col("transport_mode").isin("BUS", "TRAM") & F.col("country").isNotNull())
            .select("transport_mode", "stop_id", "sp_number", "stop_name", "official_name", "country")
            .dropDuplicates(["stop_id"]).limit(8).show(truncate=False))

    # Keep Swiss stops. Stops not found in the list are kept: no evidence they are foreign.
    swiss = located.filter(F.col("country").isNull() | (F.col("country") == "CH"))

    # 1. Aggregate: one row per transport mode and stop
    per_stop = (swiss
                .groupBy("transport_mode", "stop_id")
                .agg(F.first("stop_name").alias("stop_name"),
                     F.count("*").alias("arrivals"),
                     F.round(F.avg("arr_delay_min"), 2).alias("avg_delay_min"),
                     F.round(100 * F.avg(F.col("is_punctual").cast("int")), 1).alias("punctual_pct")))

    # 2. Keep only stops with enough arrivals
    eligible = per_stop.filter(F.col("arrivals") >= Q1_MIN_ARRIVALS)
    print(f"Q1 - stops: {per_stop.count():,} · with at least {Q1_MIN_ARRIVALS} arrivals: {eligible.count():,}")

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


def q4():
    """Q4 - Train punctuality by hour of the day (weekdays and weekend separately)."""
    # dayofweek: 1 = Sunday, 7 = Saturday
    trains = (train_arrivals
              .withColumn("day_type", F.when(F.dayofweek("operating_day").isin(1, 7), "weekend")
                                       .otherwise("weekday"))
              .withColumn("period", F.when(F.col("arr_hour").isin(Q4_PEAK_HOURS), "peak")
                                     .otherwise("off-peak")))
    metrics = [F.count("*").alias("arrivals"),
               F.round(F.avg("arr_delay_min"), 2).alias("avg_delay_min"),
               F.round(100 * F.avg(F.col("is_punctual").cast("int")), 1).alias("punctual_pct")]

    # 1. Punctuality for each hour of the day
    by_hour = trains.groupBy("day_type", "arr_hour").agg(*metrics).orderBy("day_type", "arr_hour")

    # 2. Peak vs off-peak, computed on the single arrivals (not as an average of the hourly values)
    by_period = trains.groupBy("day_type", "period").agg(*metrics).orderBy("day_type", "period")

    # Check: every arrival belongs to exactly one hour
    total = train_arrivals.count()
    summed = by_hour.agg(F.sum("arrivals")).first()[0]
    no_hour = train_arrivals.filter(F.col("arr_hour").isNull()).count()
    print(f"\nQ4 - train arrivals: {total:,} · summed over hours: {summed:,} · without hour: {no_hour:,}")

    print("Q4 - punctuality by hour:")
    by_hour.show(48, truncate=False)
    print("Q4 - peak (7-9, 17-19) vs off-peak:")
    by_period.show(truncate=False)
    save(by_hour, "q4_hours")
    save(by_period, "q4_peak")


def q5():
    """Q5 - Delay gained or recovered along train journeys, by service category."""
    # Real stops only (no pass-through points), with one scheduled time to sort them
    stops = (data
             .filter((F.col("transport_mode") == "ZUG") & ~F.col("is_pass_through"))
             .withColumn("sched_time", F.coalesce("arr_scheduled", "dep_scheduled"))
             .filter(F.col("sched_time").isNotNull()))

    # 1. Number the stops of each journey from the start and from the end (window functions).
    #    Same scheduled minute: the origin (no arrival) comes first, the terminus (no departure) last.
    journey = Window.partitionBy("operating_day", "journey_id")
    from_start = journey.orderBy(F.col("sched_time").asc(), F.col("arr_scheduled").isNotNull(),
                                 F.col("dep_scheduled").isNull(), F.col("stop_id").asc())
    from_end = journey.orderBy(F.col("sched_time").desc(), F.col("dep_scheduled").isNotNull(),
                               F.col("arr_scheduled").isNull(), F.col("stop_id").desc())
    numbered = (stops
                .withColumn("n_start", F.row_number().over(from_start))
                .withColumn("n_end", F.row_number().over(from_end)))

    # 2. One row per journey: departure delay at the first stop, arrival delay at the last stop
    ok = ~F.col("is_cancelled")
    journeys = (numbered
                .groupBy("operating_day", "journey_id")
                .agg(F.min("service_category").alias("service_category"),
                     F.count("*").alias("stops"),
                     F.max(F.when((F.col("n_start") == 1) & ok, F.col("dep_delay_min"))).alias("start_delay"),
                     F.max(F.when((F.col("n_end") == 1) & ok, F.col("arr_delay_min"))).alias("end_delay"))
                .filter(F.col("stops") >= 2)
                .withColumn("change", F.col("end_delay") - F.col("start_delay"))
                .cache())

    total = journeys.count()
    measured = journeys.filter(F.col("change").isNotNull())
    print(f"\nQ5 - train journeys with at least 2 stops: {total:,} · "
          f"measured at both ends: {measured.count():,} ({100 * measured.count() / total:.1f}%)")

    # 3. Aggregate by service category (change is empty if one of the two ends was not measured)
    known = F.col("change").isNotNull()
    by_category = (journeys
                   .groupBy("service_category")
                   .agg(F.count("*").alias("journeys"),
                        F.count("change").alias("measured"),
                        F.round(F.avg("stops"), 1).alias("avg_stops"),
                        F.round(F.avg(F.when(known, F.col("start_delay"))), 2).alias("avg_start_delay"),
                        F.round(F.avg(F.when(known, F.col("end_delay"))), 2).alias("avg_end_delay"),
                        F.round(F.avg("change"), 2).alias("avg_change"),
                        F.round(F.median("change"), 2).alias("median_change"),
                        F.round(100 * F.avg((F.col("change") >= Q5_MIN_CHANGE).cast("int")), 1).alias("gained_pct"),
                        F.round(100 * F.avg((F.col("change") <= -Q5_MIN_CHANGE).cast("int")), 1).alias("recovered_pct"))
                   .filter(F.col("measured") >= Q5_MIN_JOURNEYS)
                   .orderBy(F.desc("avg_change")))

    # 4. Do trains that start late arrive late? (same 3-minute threshold as punctuality)
    by_start = (measured
                .withColumn("start", F.when(F.col("start_delay") < 3, "on time").otherwise("late"))
                .groupBy("start")
                .agg(F.count("*").alias("journeys"),
                     F.round(F.avg("start_delay"), 2).alias("avg_start_delay"),
                     F.round(F.avg("end_delay"), 2).alias("avg_end_delay"),
                     F.round(100 * F.avg((F.col("end_delay") < 3).cast("int")), 1).alias("end_punctual_pct"))
                .orderBy("start"))

    print("Q5 - all measured journeys:")
    (measured.agg(F.round(F.avg("start_delay"), 2).alias("avg_start_delay"),
                  F.round(F.avg("end_delay"), 2).alias("avg_end_delay"),
                  F.round(F.avg("change"), 2).alias("avg_change"),
                  F.round(F.median("change"), 2).alias("median_change")).show())
    print(f"Q5 - by service category (at least {Q5_MIN_JOURNEYS} measured journeys):")
    by_category.show(30, truncate=False)
    print("Q5 - arrival at the last stop, by delay at the first stop:")
    by_start.show(truncate=False)
    save(by_category, "q5_categories")
    save(by_start, "q5_start_vs_end")


QUERIES = {"q1": q1, "q2": q2, "q3": q3, "q4": q4, "q5": q5}
for name in RUN:
    QUERIES[name]()

print(f"\nDone in {time.time() - t0:.1f} s")
spark.stop()
