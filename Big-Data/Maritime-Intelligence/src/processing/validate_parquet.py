
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("MaritimeParquetValidation")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ais_path = "data/processed/ais_parquet"
ports_path = "data/processed/ports_parquet"

report = []

def log(message):
    print(message)
    report.append(str(message))

log("========== AIS PARQUET VALIDATION ==========")

ais = spark.read.parquet(ais_path)

ais_count = ais.count()
log(f"AIS records: {ais_count}")

log("\nAIS SCHEMA:")
ais.printSchema()

critical_columns = [
    "MMSI",
    "BaseDateTime",
    "LAT",
    "LON",
    "SOG",
    "COG"
]

log("\nAIS NULL VALUES:")

null_expressions = [
    F.sum(F.col(c).isNull().cast("long")).alias(c)
    for c in critical_columns
]

null_counts = ais.agg(*null_expressions).first().asDict()

for column, count in null_counts.items():
    log(f"{column}: {count}")

invalid_coordinates = ais.filter(
    (F.col("LAT") < -90) |
    (F.col("LAT") > 90) |
    (F.col("LON") < -180) |
    (F.col("LON") > 180)
).count()

negative_speed = ais.filter(F.col("SOG") < 0).count()

invalid_course = ais.filter(
    (F.col("COG") < 0) |
    (F.col("COG") > 360)
).count()

repeated_records = ais.filter(
    F.col("records_same_mmsi_timestamp") > 1
).select(
    "MMSI",
    "BaseDateTime"
).distinct().count()

log("\nAIS DATA QUALITY:")
log(f"Invalid coordinates: {invalid_coordinates}")
log(f"Negative speed records: {negative_speed}")
log(f"Invalid course records: {invalid_course}")
log(f"Repeated MMSI-timestamp groups: {repeated_records}")

log("\nAIS DATE RANGE:")

ais.select(
    F.min("BaseDateTime").alias("earliest"),
    F.max("BaseDateTime").alias("latest")
).show(truncate=False)

log("\n========== PORT PARQUET VALIDATION ==========")

ports = spark.read.parquet(ports_path)

ports_count = ports.count()
log(f"Port records: {ports_count}")

log("\nPORT SCHEMA:")
ports.printSchema()

log("\nPORT NULL VALUES:")

port_nulls = ports.agg(
    *[
        F.sum(F.col(c).isNull().cast("long")).alias(c)
        for c in ["Country", "Port Name", "UN Code"]
    ]
).first().asDict()

for column, count in port_nulls.items():
    log(f"{column}: {count}")

log("\nPORT ACTIVITY SUMMARY:")

ports.select(
    F.sum("Vessels in Port").alias("total_vessels"),
    F.sum("Arrivals(Last 24 Hours)").alias("total_arrivals"),
    F.sum("Departures(Last 24 Hours)").alias("total_departures")
).show()

log("\n========== FINAL VALIDATION SUMMARY ==========")

log(f"AIS records validated: {ais_count}")
log(f"Port records validated: {ports_count}")

if ais_count == 7166906 and ports_count == 480:
    log("RECORD COUNT VALIDATION: PASSED")
else:
    log("RECORD COUNT VALIDATION: REVIEW REQUIRED")

with open("reports/parquet_validation.txt", "w", encoding="utf-8") as file:
    file.write("\n".join(report))

log("\nValidation report saved: reports/parquet_validation.txt")

spark.stop()

