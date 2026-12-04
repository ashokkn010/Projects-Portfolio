from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Maritime_HDFS_Integration_Test")
    .master("local[*]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

datasets = {
    "AIS Processed": (
        "hdfs://localhost:9000/maritime/data/processed/ais/ais_parquet",
        7166906
    ),
    "Ports Processed": (
        "hdfs://localhost:9000/maritime/data/processed/ports/ports_parquet",
        480
    ),
    "AIS Regional Analytics": (
        "hdfs://localhost:9000/maritime/data/analytics/ais_regional_activity",
        89
    )
}

try:
    print("\n========== PYSPARK HDFS INTEGRATION TEST ==========")

    for name, (path, expected_count) in datasets.items():
        print(f"\nTesting: {name}")
        print("HDFS Path:", path)

        df = spark.read.parquet(path)
        actual_count = df.count()

        print("Actual records:", actual_count)
        print("Expected records:", expected_count)

        if actual_count == expected_count:
            print("RESULT: PASSED")
        else:
            print("RESULT: FAILED")

    print("\n========== TEST COMPLETED ==========")

finally:
    spark.stop()
