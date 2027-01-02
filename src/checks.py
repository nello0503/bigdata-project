"""Side checks: data quality and the detail figures quoted in the report.

Input:  data/parquet/istdaten/, data/processed/, data/results/
Output: printed on screen (saved in docs/checks_output.txt)
Usage:  python src/checks.py | tee docs/checks_output.txt
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("checks")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

raw = spark.read.parquet("data/parquet/istdaten")
data = spark.read.parquet("data/processed/istdaten")
ref = spark.read.parquet("data/processed/service_points").select("stop_id", "country", "canton")

arrivals = data.filter(F.col("arr_delay_min").isNotNull()
                       & ~F.col("is_cancelled") & ~F.col("is_pass_through"))
trains = arrivals.filter(F.col("transport_mode") == "ZUG").cache()

count = F.count("*").alias("arrivals")
delay = F.round(F.avg("arr_delay_min"), 2).alias("avg_delay_min")
weekend = F.dayofweek("operating_day").isin(1, 7)


def measured(column):
    return F.round(100 * F.avg((F.col(column) == "REAL").cast("int")), 1).alias("measured_pct")


def section(title):
    print(f"\n=== {title} ===")


section("Rows per day")
raw.groupBy("operating_day").count().orderBy("operating_day").show()
rows = raw.count()
print(f"Average per day: {rows / 7:,.0f} · estimate for one year: {rows / 7 * 365 / 1e6:,.0f} million")

section("Duplicated rows")
print(f"Identical copies: {rows - raw.distinct().count():,} of {rows:,}")

section("Measured arrivals (REAL) by transport mode, 31/10/2026")
(raw.filter((F.col("operating_day") == "2026-10-31") & F.col("ANKUNFTSZEIT").isNotNull())
    .groupBy(F.upper("PRODUKT_ID").alias("mode")).agg(count, measured("AN_PROGNOSE_STATUS"))
    .orderBy(F.desc("arrivals")).show())

section("Measured train arrivals, stops with code 85 (cancelled stops included)")
scheduled = data.filter((F.col("transport_mode") == "ZUG") & F.col("arr_scheduled").isNotNull())
scheduled.agg(count, measured("arr_status")).show()

section("Measured train arrivals by country and canton (cancelled stops and transits excluded)")
located = (scheduled.filter(~F.col("is_cancelled") & ~F.col("is_pass_through"))
                    .join(F.broadcast(ref), on="stop_id", how="left").cache())
located.groupBy("country").agg(count, measured("arr_status")).show()
located.filter(F.col("country") == "CH").groupBy("canton").agg(count, measured("arr_status")) \
       .orderBy("measured_pct").show(5)

section("Swiss stations of SH and BS without any measured arrival")
empty = (located.filter(F.col("canton").isin("SH", "BS")).groupBy("canton", "stop_id", "stop_name")
                .agg(count, measured("arr_status")).filter(F.col("measured_pct") == 0))
empty.orderBy("canton", "stop_name").show(20, truncate=False)
located.join(empty.select("stop_id"), on="stop_id").groupBy("operator_name").agg(count) \
       .orderBy(F.desc("arrivals")).show(5, truncate=False)

section("Q1 details: Jura stations, Camedo, Samnaun-Dorf, Bruderholz")
trains.filter(F.col("stop_id").isin("8500179", "8500180", "8500181")) \
      .groupBy("operator_name", "line").agg(count).show(truncate=False)
trains.filter(F.col("stop_name") == "Camedo").groupBy("operator", "service_category").agg(count, delay).show()
arrivals.filter((F.col("stop_id") == "858362301") & ~F.col("is_punctual")).agg(count, delay).show()
arrivals.filter(F.col("stop_id").isin("858929901", "858929903")).groupBy("stop_id", "line").agg(count, delay).show()

section("Q2 details: least and most punctual operators (at least 1,000 arrivals)")
operators = (spark.read.parquet("data/results/q2_operators").filter(F.col("arrivals") >= 1000)
                  .select("operator_name", "journeys", "arrivals", "punctual_pct"))
operators.orderBy("punctual_pct").show(3, truncate=False)
operators.orderBy(F.desc("punctual_pct")).show(3, truncate=False)

section("Q2 details: SZU journeys with cancelled stops, by day")
(data.filter((F.col("transport_mode") == "ZUG") & (F.col("operator") == "SZU"))
     .groupBy("operating_day", "journey_id").agg(F.max(F.col("is_cancelled").cast("int")).alias("cancelled"))
     .groupBy("operating_day").agg(F.count("*").alias("journeys"),
                                   F.round(100 * F.avg("cancelled"), 1).alias("cancelled_pct"))
     .orderBy("operating_day").show())

section("Q3 details: operators in Appenzell Ausserrhoden (AR)")
(trains.join(F.broadcast(ref), on="stop_id").filter(F.col("canton") == "AR").groupBy("operator")
       .agg(count, F.round(100 * F.avg(F.col("is_punctual").cast("int")), 1).alias("punctual_pct"))
       .orderBy(F.desc("arrivals")).show())

section("Q4 details: share of night services (SN) between 2 and 4, weekend")
trains.filter(weekend & F.col("arr_hour").isin(2, 3)) \
      .agg(count, F.round(100 * F.avg((F.col("service_category") == "SN").cast("int")), 1).alias("sn_pct")).show()

section("Midnight error by operator (corrected delays)")
raw_delay = (F.unix_timestamp("arr_actual") - F.unix_timestamp("arr_scheduled")) / 60
data.filter((F.col("arr_status") == "REAL") & (raw_delay < -720) & F.col("arr_delay_min").isNotNull()) \
    .groupBy("operator").count().orderBy(F.desc("count")).show()

spark.stop()
