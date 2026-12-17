"""Experiment: compare CSV and Parquet in disk space and query time.

Input:  data/raw/*_istdaten.csv and data/parquet/istdaten/ (run convert_parquet.py first)
Output: printed results (save them with: | tee docs/parquet_benchmark_7days.txt)
Usage:  python src/benchmark_formats.py
"""
import glob
import os
import statistics
import time
from pyspark.sql import SparkSession, functions as F

CSV = "data/raw/*_istdaten.csv"
PARQUET = "data/parquet/istdaten"

spark = (SparkSession.builder.appName("benchmark_formats")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def size_mb(path):
    """Size in MB of a file, a set of files given with a '*' pattern, or a directory."""
    matches = glob.glob(path)
    if matches and all(os.path.isfile(f) for f in matches):
        return sum(os.path.getsize(f) for f in matches) / 1024**2
    return sum(os.path.getsize(os.path.join(root, f))
               for root, _, files in os.walk(path) for f in files) / 1024**2


readers = {
    "CSV": lambda: spark.read.csv(CSV, sep=";", header=True),
    "Parquet": lambda: spark.read.parquet(PARQUET),
}
# Benchmark queries: not analysis questions, chosen to represent typical operations
queries = {
    "count all rows": lambda d: d.count(),
    "trains per category (2 columns)": lambda d: d.filter(F.col("PRODUKT_ID") == "Zug")
                                                  .groupBy("VERKEHRSMITTEL_TEXT").count().collect(),
}


def bench(read, query, runs=3):
    """Median time of `runs` executions, after one warm-up run that is not measured."""
    query(read())
    times = []
    for _ in range(runs):
        t = time.time()
        query(read())
        times.append(time.time() - t)
    return statistics.median(times)


parquet_files = [f for _, _, fs in os.walk(PARQUET) for f in fs if f.endswith(".parquet")]
csv_mb, pq_mb = size_mb(CSV), size_mb(PARQUET)

print("\n=== Storage ===")
print(f"CSV:     {csv_mb:8.1f} MB ({len(glob.glob(CSV))} files)")
print(f"Parquet: {pq_mb:8.1f} MB ({len(parquet_files)} files)")
print(f"Reduction: {100 * (1 - pq_mb / csv_mb):.1f}%")

print("\n=== Query time (median of 3 runs, seconds) ===")
print(f"{'Query':35} {'CSV':>8} {'Parquet':>8} {'Speed-up':>9}")
for name, q in queries.items():
    t_csv = bench(readers["CSV"], q)
    t_pq = bench(readers["Parquet"], q)
    print(f"{name:35} {t_csv:8.2f} {t_pq:8.2f} {t_csv / t_pq:8.1f}x")

spark.stop()
