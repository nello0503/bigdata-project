"""Pipeline step: analytics queries Q1-Q5 on the processed data.

Input:  data/processed/istdaten/ (cleaned data with delay columns)
Output: data/results/<query>/    (one small Parquet table per query)
Usage:  python src/queries.py
"""
import time
from pyspark.sql import SparkSession, Window, functions as F

PROCESSED = "data/processed/istdaten"
RESULTS = "data/results"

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

    # Check: how many stops per mode, before and after the threshold
    print("\nQ1 - stops per transport mode (all / with at least "
          f"{Q1_MIN_ARRIVALS} arrivals):")
    (per_stop.groupBy("transport_mode")
             .agg(F.count("*").alias("stops"),
                  F.sum((F.col("arrivals") >= Q1_MIN_ARRIVALS).cast("int")).alias("eligible"))
             .orderBy("transport_mode")
             .show())

    print("Q1 - result:")
    top.show(40, truncate=False)
    save(top, "q1_top_stops_by_mode")


q1()

print(f"\nDone in {time.time() - t0:.1f} s")
spark.stop()
