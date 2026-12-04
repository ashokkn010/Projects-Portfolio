
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ValidateVesselAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

base_path = "data/processed/analytics"

datasets = {
    "Vessel Summary": base_path + "/vessel_summary",
    "Vessel Type Distribution": base_path + "/vessel_type_distribution",
    "Speed Distribution": base_path + "/speed_distribution",
    "Geographic Activity": base_path + "/geographic_activity"
}

for name, path in datasets.items():
    print("\n========== " + name.upper() + " ==========")

    df = spark.read.parquet(path)

    print("Total records:", df.count())
    print("Schema:")
    df.printSchema()

    print("Sample records:")
    df.show(10, truncate=False)

print("\nALL FOUR ANALYTICS DATASETS VALIDATED!")

spark.stop()
