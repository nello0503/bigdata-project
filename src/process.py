"""Pipeline step: clean the data and compute delays.

Input:  data/parquet/istdaten/   (raw content, all columns as text)
Output: data/processed/istdaten/ (cleaned data with delay columns, partitioned by day)
Usage:  python src/process.py
"""
import os
import time
from pyspark.sql import SparkSession, functions as F

PARQUET = "data/parquet/istdaten"
PROCESSED = "data/processed/istdaten"

SCHEDULED_FMT = "dd.MM.yyyy HH:mm"      # scheduled times, no seconds
ACTUAL_FMT = "dd.MM.yyyy HH:mm:ss"      # actual/forecast times, with seconds

FLAGS = {                               # text flag column -> boolean column
    "FAELLT_AUS_TF": "is_cancelled",
    "ZUSATZFAHRT_TF": "is_extra",
    "DURCHFAHRT_TF": "is_pass_through",
}

MIN_PLAUSIBLE_DELAY = -30    # earlier than 30 minutes is treated as a measurement error
MAX_MIDNIGHT_FIX = 60        # a midnight correction is accepted only if the result is <= 60 min
PUNCTUALITY_THRESHOLD = 3    # minutes, SBB definition of punctuality

spark = (SparkSession.builder.appName("process")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()

# 1. Read the Parquet data (lazy: nothing is read until an action is called)
df = spark.read.parquet(PARQUET)
print(f"Rows read: {df.count():,}")

# 2. Normalize transport mode: 'Bus' and 'BUS' must be the same value
df = df.withColumn("PRODUKT_ID", F.upper(F.trim(F.col("PRODUKT_ID"))))

# 3. Keep only Swiss stops (UIC country code 85 = first two digits of BPUIC)
df = df.filter(F.substring("BPUIC", 1, 2) == "85")
print(f"Rows after Swiss filter: {df.count():,}")

# 4. Convert times from text to timestamps (two different formats)
df = (df
      .withColumn("arr_scheduled", F.to_timestamp("ANKUNFTSZEIT", SCHEDULED_FMT))
      .withColumn("arr_actual",    F.to_timestamp("AN_PROGNOSE",  ACTUAL_FMT))
      .withColumn("dep_scheduled", F.to_timestamp("ABFAHRTSZEIT", SCHEDULED_FMT))
      .withColumn("dep_actual",    F.to_timestamp("AB_PROGNOSE",  ACTUAL_FMT)))

# 5. Convert text flags ('true'/'false') to booleans
for text_col, bool_col in FLAGS.items():
    df = df.withColumn(bool_col, F.lower(F.col(text_col)) == "true")

# 6. Compute delays in minutes, only where the actual time was measured (REAL)
def delay_minutes(actual, scheduled, status):
    raw = (F.unix_timestamp(actual) - F.unix_timestamp(scheduled)) / 60
    # Midnight error: actual time recorded with the date of the previous day (-24 h).
    # The fix is applied only if the corrected value is a plausible delay;
    # otherwise the actual time itself is wrong and the delay is left empty.
    fixed = raw + 1440
    minutes = (F.when(raw < -720, F.when(fixed <= MAX_MIDNIGHT_FIX, fixed))
                .when(raw > 720, None)
                .otherwise(raw))
    # Keep only measured (REAL) and plausible values; otherwise leave empty
    return F.when((F.col(status) == "REAL") & (minutes >= MIN_PLAUSIBLE_DELAY),
                  F.round(minutes, 2))

df = (df
      .withColumn("arr_delay_min", delay_minutes("arr_actual", "arr_scheduled", "AN_PROGNOSE_STATUS"))
      .withColumn("dep_delay_min", delay_minutes("dep_actual", "dep_scheduled", "AB_PROGNOSE_STATUS")))

# 7. Support columns for the analysis
df = (df
      .withColumn("arr_hour", F.hour("arr_scheduled"))
      .withColumn("is_punctual", F.col("arr_delay_min") < PUNCTUALITY_THRESHOLD))

# 8. Select and rename the columns used by the analysis, then write
df = df.select(
    "operating_day",
    F.col("FAHRT_BEZEICHNER").alias("journey_id"),
    F.col("BETREIBER_ABK").alias("operator"),
    F.col("BETREIBER_NAME").alias("operator_name"),
    F.col("PRODUKT_ID").alias("transport_mode"),
    F.col("LINIEN_TEXT").alias("line"),
    F.col("VERKEHRSMITTEL_TEXT").alias("service_category"),
    F.col("BPUIC").alias("stop_id"),
    F.col("HALTESTELLEN_NAME").alias("stop_name"),
    "arr_scheduled", "arr_actual", F.col("AN_PROGNOSE_STATUS").alias("arr_status"),
    "dep_scheduled", "dep_actual", F.col("AB_PROGNOSE_STATUS").alias("dep_status"),
    "arr_delay_min", "dep_delay_min", "arr_hour", "is_punctual",
    "is_cancelled", "is_extra", "is_pass_through",
)

df.write.mode("overwrite").partitionBy("operating_day").parquet(PROCESSED)

# Check 8: read back what was written
out = spark.read.parquet(PROCESSED)
size_mb = sum(os.path.getsize(os.path.join(r, f))
              for r, _, fs in os.walk(PROCESSED) for f in fs) / 1024**2
print(f"\nWritten: {out.count():,} rows, {len(out.columns)} columns, {size_mb:.1f} MB -> {PROCESSED}")
out.printSchema()

print(f"Done in {time.time() - t0:.1f} s")
spark.stop()
