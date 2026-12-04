
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("MaritimeDuplicateInspection")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

ais_path = "data/raw/ais/extracted/AIS_2022_03_31.csv"
ports_path = "data/raw/ports/extracted/Port_Data.csv"

ais = (
    spark.read
    .option("header", "true")
    .csv(ais_path)
)

ports = (
    spark.read
    .option("header", "true")
    .csv(ports_path)
)

print("\n========== AIS DUPLICATE INSPECTION ==========")

duplicate_groups = (
    ais.groupBy("MMSI", "BaseDateTime")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate groups:", duplicate_groups.count())

print("\nNumber of rows belonging to duplicate groups:")
print(
    duplicate_groups
    .agg(F.sum("count"))
    .first()[0]
)

print("\nSample duplicate groups:")
duplicate_groups.show(10, truncate=False)

print("\nSample duplicate AIS records:")

duplicate_records = ais.join(
    duplicate_groups.select("MMSI", "BaseDateTime"),
    ["MMSI", "BaseDateTime"],
    "inner"
)

duplicate_records.show(10, truncate=False)

print("\n========== INVALID COURSE INSPECTION ==========")

ais_course = ais.withColumn("COG", F.col("COG").cast("double"))

ais_course.filter(
    (F.col("COG") < 0) | (F.col("COG") > 360)
).select(
    "MMSI", "BaseDateTime", "COG", "LAT", "LON"
).show(10, truncate=False)

print("\n========== PORT DUPLICATE CODE INSPECTION ==========")

duplicate_ports = (
    ports.filter(
        F.col("UN Code").isNotNull() &
        (F.trim(F.col("UN Code")) != "")
    )
    .groupBy("UN Code")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate UN Code groups:", duplicate_ports.count())

duplicate_ports.show(truncate=False)

print("\nDuplicate port records:")

ports.join(
    duplicate_ports.select("UN Code"),
    "UN Code",
    "inner"
).show(20, truncate=False)

print("\nDuplicate inspection completed!")

spark.stop()
