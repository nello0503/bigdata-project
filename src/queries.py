"""Pipeline step: analytics queries Q1-Q5 on the processed data.

Input:  data/processed/istdaten/ (cleaned data with delay columns)
Output: data/results/<query>/    (one small Parquet table per query)
Usage:  python src/queries.py
"""
import time
from pyspark.sql import SparkSession, functions as F

PROCESSED = "data/processed/istdaten"
RESULTS = "data/results"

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

# Check: size of the common base
total = data.count()
n_arr = arrivals.count()
n_train = train_arrivals.count()
print(f"Rows in processed data: {total:,}")
print(f"Valid arrivals:         {n_arr:,} ({100 * n_arr / total:.1f}%)")
print(f"Valid train arrivals:   {n_train:,}")
print("Train punctuality on valid arrivals: "
      f"{100 * train_arrivals.filter('is_punctual').count() / n_train:.1f}%")

# --- Queries will be added here, one function per question ---

print(f"\nDone in {time.time() - t0:.1f} s")
spark.stop()
