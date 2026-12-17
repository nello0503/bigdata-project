"""Pipeline step: convert the raw CSV files of the landing area to Parquet.

Input:  data/raw/*_istdaten.csv
Output: data/parquet/istdaten/  (partitioned by operating_day, content unchanged)
Usage:  python src/convert_parquet.py
"""
import time
from pyspark.sql import SparkSession, functions as F

CSV = "data/raw/*_istdaten.csv"
PARQUET = "data/parquet/istdaten"

spark = (SparkSession.builder.appName("convert_parquet")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

t0 = time.time()

# Read all daily CSV files as one table (';' separator, first row = header)
df = spark.read.csv(CSV, sep=";", header=True)

# Add the operating day as a real date, used to partition the data
df = df.withColumn("operating_day", F.to_date("BETRIEBSTAG", "dd.MM.yyyy"))

# Write Parquet, one folder per day; content is unchanged (all columns stay as text)
df.write.mode("overwrite").partitionBy("operating_day").parquet(PARQUET)

print(f"Conversion completed in {time.time() - t0:.1f} s -> {PARQUET}")
spark.stop()
