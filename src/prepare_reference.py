"""Prepare the reference dataset (service points) for the analytics joins.

Input:   data/raw/reference/service_points.csv   (as downloaded, 56 columns)
Output:  data/processed/service_points/           (Parquet, one file, not partitioned)
Usage:   python src/prepare_reference.py
"""
import time

from pyspark.sql import SparkSession, functions as F

SOURCE = "data/raw/reference/service_points.csv"
TARGET = "data/processed/service_points"

# source column -> new name (same English naming as the processed Ist-Daten)
COLUMNS = {
    "number": "stop_id",
    "designationOfficial": "official_name",
    "isoCountryCode": "country",
    "cantonAbbreviation": "canton",
    "cantonName": "canton_name",
    "municipalityName": "municipality",
}


def main():
    t0 = time.time()
    spark = (SparkSession.builder.appName("prepare-reference")
             .config("spark.driver.memory", "4g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    raw = spark.read.csv(SOURCE, sep=";", header=True)
    print(f"Raw rows: {raw.count():,} · columns: {len(raw.columns)}")

    ref = raw.select(
        *[F.col(src).alias(dst) for src, dst in COLUMNS.items()],
        F.col("wgs84East").cast("double").alias("lon"),
        F.col("wgs84North").cast("double").alias("lat"),
    )

    # Safety check: a duplicated key would multiply rows in the joins
    rows, distinct = ref.count(), ref.select("stop_id").distinct().count()
    if rows != distinct:
        raise SystemExit(f"STOP: stop_id not unique ({rows:,} rows, {distinct:,} distinct)")
    print(f"stop_id unique: {distinct:,}")

    ref.coalesce(1).write.mode("overwrite").parquet(TARGET)

    check = spark.read.parquet(TARGET)
    print(f"\nWritten: {check.count():,} rows · columns: {check.columns}")
    print("\nBy country (top 5):")
    check.groupBy("country").count().orderBy(F.desc("count")).show(5)
    ch = check.filter(F.col("country") == "CH")
    print(f"CH service points without canton: {ch.filter(F.col('canton').isNull()).count():,} of {ch.count():,}")
    print(f"Distinct cantons: {ch.select('canton').distinct().count()}")
    check.filter(F.col("stop_id").isin("8507000", "8505584")).show(truncate=False)

    print(f"Done in {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
