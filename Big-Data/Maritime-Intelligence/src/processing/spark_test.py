
from pyspark.sql import SparkSession

print("Starting Maritime Intelligence Spark Test...")

spark = (
    SparkSession.builder
    .appName("MaritimeIntelligence")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

print("\nSpark Version:", spark.version)

vessels = [
    (101, "Cargo Ship", "Singapore", 18.5),
    (102, "Tanker", "Mumbai", 14.2),
    (103, "Container Ship", "Rotterdam", 20.1),
    (104, "Cargo Ship", "Chennai", 16.8),
    (105, "Tanker", "Dubai", 12.5)
]

columns = ["vessel_id", "vessel_type", "port", "speed_knots"]

df = spark.createDataFrame(vessels, columns)

print("\nVessel Dataset:")
df.show()

print("\nVessel Schema:")
df.printSchema()

print("\nAverage Vessel Speed:")
df.groupBy("vessel_type").avg("speed_knots").show()

print("\nSpark test completed successfully!")

spark.stop()
