
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("MaritimeDataQualityValidation")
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

ais = (
    ais.withColumn("LAT", F.col("LAT").cast("double"))
    .withColumn("LON", F.col("LON").cast("double"))
    .withColumn("SOG", F.col("SOG").cast("double"))
    .withColumn("COG", F.col("COG").cast("double"))
)

print("\n========== AIS DATA QUALITY ==========")

print("\nInvalid latitude:")
print(ais.filter((F.col("LAT") < -90) | (F.col("LAT") > 90)).count())

print("\nInvalid longitude:")
print(ais.filter((F.col("LON") < -180) | (F.col("LON") > 180)).count())

print("\nNegative speed:")
print(ais.filter(F.col("SOG") < 0).count())

print("\nCourse outside 0-360:")
print(ais.filter((F.col("COG") < 0) | (F.col("COG") > 360)).count())

print("\nInvalid timestamp:")
print(
    ais.filter(
        F.to_timestamp("BaseDateTime").isNull()
    ).count()
)

print("\nDuplicate MMSI and timestamp combinations:")

duplicates = (
    ais.groupBy("MMSI", "BaseDateTime")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print(duplicates)

print("\n========== PORT DATA QUALITY ==========")

ports = (
    ports.withColumn(
        "Vessels in Port",
        F.col("Vessels in Port").cast("double")
    )
    .withColumn(
        "Departures(Last 24 Hours)",
        F.col("Departures(Last 24 Hours)").cast("double")
    )
    .withColumn(
        "Arrivals(Last 24 Hours)",
        F.col("Arrivals(Last 24 Hours)").cast("double")
    )
    .withColumn(
        "Expected Arrivals",
        F.col("Expected Arrivals").cast("double")
    )
)

print("\nDuplicate UN Codes:")

print(
    ports.filter(
        F.col("UN Code").isNotNull()
    )
    .groupBy("UN Code")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("\nNegative vessel counts:")
print(ports.filter(F.col("Vessels in Port") < 0).count())

print("\nNegative arrivals:")
print(ports.filter(F.col("Arrivals(Last 24 Hours)") < 0).count())

print("\nNegative departures:")
print(ports.filter(F.col("Departures(Last 24 Hours)") < 0).count())

print("\nData quality validation completed!")

spark.stop()

