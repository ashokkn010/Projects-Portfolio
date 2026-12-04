
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("MaritimeGeographicRegionalAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ais_path = "data/processed/ais_parquet"
ports_path = "data/processed/ports_parquet"
output_path = "data/processed/analytics"

print("========== GEOGRAPHIC AND REGIONAL ANALYTICS ==========")

ais = spark.read.parquet(ais_path)

ais = ais.filter(
    F.col("LAT").between(-90, 90)
    & F.col("LON").between(-180, 180)
    & F.col("MMSI").isNotNull()
)

ais_regional = ais.withColumn(
    "Latitude_Region_Start",
    F.floor(F.col("LAT") / 5) * 5
).withColumn(
    "Longitude_Region_Start",
    F.floor(F.col("LON") / 5) * 5
).groupBy(
    "Latitude_Region_Start",
    "Longitude_Region_Start"
).agg(
    F.count("*").alias("AIS_Observations"),
    F.countDistinct("MMSI").alias("Unique_Vessels"),
    F.round(F.avg("SOG"), 2).alias("Average_Speed_Knots"),
    F.round(F.max("SOG"), 2).alias("Maximum_Speed_Knots")
).orderBy(F.desc("AIS_Observations"))

ais_regional.write.mode("overwrite").parquet(
    output_path + "/ais_regional_activity"
)

print("\nAIS REGIONAL ACTIVITY:")
print("Total geographic grid regions:", ais_regional.count())
ais_regional.show(20, truncate=False)

ports = spark.read.parquet(ports_path)

ports = ports.withColumn(
    "Vessels_In_Port",
    F.col("Vessels in Port").cast("double")
).withColumn(
    "Recent_Arrivals",
    F.col("Arrivals(Last 24 Hours)").cast("double")
).withColumn(
    "Recent_Departures",
    F.col("Departures(Last 24 Hours)").cast("double")
).withColumn(
    "Expected_Arrivals",
    F.col("Expected Arrivals").cast("double")
)

global_region_summary = ports.groupBy(
    "Area Global"
).agg(
    F.countDistinct("Port Name").alias("Total_Ports"),
    F.sum("Vessels_In_Port").alias("Total_Vessels_In_Port"),
    F.sum("Recent_Arrivals").alias("Total_Arrivals"),
    F.sum("Recent_Departures").alias("Total_Departures"),
    F.sum("Expected_Arrivals").alias("Total_Expected_Arrivals")
).orderBy(F.desc("Total_Vessels_In_Port"))

global_region_summary.write.mode("overwrite").parquet(
    output_path + "/port_global_region_summary"
)

print("\nPORT ACTIVITY BY GLOBAL REGION:")
global_region_summary.show(30, truncate=False)

local_region_summary = ports.groupBy(
    "Area Global",
    "Area Local"
).agg(
    F.countDistinct("Port Name").alias("Total_Ports"),
    F.sum("Vessels_In_Port").alias("Total_Vessels_In_Port"),
    F.sum("Recent_Arrivals").alias("Total_Arrivals"),
    F.sum("Recent_Departures").alias("Total_Departures"),
    F.sum("Expected_Arrivals").alias("Total_Expected_Arrivals")
).orderBy(F.desc("Total_Vessels_In_Port"))

local_region_summary.write.mode("overwrite").parquet(
    output_path + "/port_local_region_summary"
)

print("\nPORT ACTIVITY BY LOCAL REGION:")
local_region_summary.show(30, truncate=False)

print("\n========== OUTPUT DATASETS ==========")
print(output_path + "/ais_regional_activity")
print(output_path + "/port_global_region_summary")
print(output_path + "/port_local_region_summary")

print("\nGEOGRAPHIC AND REGIONAL ANALYTICS COMPLETED SUCCESSFULLY!")

spark.stop()
