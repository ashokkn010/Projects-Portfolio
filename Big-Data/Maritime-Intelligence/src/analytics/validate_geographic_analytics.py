
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ValidateGeographicAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

base_path = "data/processed/analytics"

datasets = {
    "AIS Regional Activity": base_path + "/ais_regional_activity",
    "Port Global Region Summary": base_path + "/port_global_region_summary",
    "Port Local Region Summary": base_path + "/port_local_region_summary"
}

status = True

for name, path in datasets.items():
    print("\n========== " + name.upper() + " ==========")

    try:
        df = spark.read.parquet(path)

        count = df.count()

        print("Total records:", count)
        print("Schema:")
        df.printSchema()

        print("Sample records:")
        df.show(15, truncate=False)

        if count == 0:
            status = False
            print("WARNING: Empty dataset")

    except Exception as e:
        status = False
        print("VALIDATION ERROR:", str(e))

print("\n========== FINAL VALIDATION ==========")

if status:
    print("ALL THREE GEOGRAPHIC ANALYTICS DATASETS VALIDATED SUCCESSFULLY!")
else:
    print("VALIDATION REQUIRES REVIEW")

spark.stop()
