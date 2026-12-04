
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("MaritimeDatasetInspection")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

def inspect_dataset(df, name, date_column=None):

    print("\n" + "=" * 55, flush=True)
    print(f"DATASET: {name}", flush=True)
    print("=" * 55, flush=True)

    # Total records
    total_records = df.count()
    print(f"\nTOTAL RECORDS: {total_records:,}", flush=True)

    # Timestamp range
    if date_column:
        date_stats = df.select(
            F.min(date_column).alias("earliest"),
            F.max(date_column).alias("latest")
        ).first()

        print(f"EARLIEST DATE: {date_stats['earliest']}", flush=True)
        print(f"LATEST DATE:   {date_stats['latest']}", flush=True)

    # Missing values
    print("\nMISSING VALUES:", flush=True)

    missing_expr = [
        F.sum(
            F.when(
                F.col(c).isNull() | (F.trim(F.col(c)) == ""),
                1
            ).otherwise(0)
        ).alias(c)
        for c in df.columns
    ]

    missing = df.agg(*missing_expr).first()

    for column in df.columns:
        print(f"{column}: {missing[column]}", flush=True)

    print("\nINSPECTION FINISHED.", flush=True)


print("\nReading AIS dataset...", flush=True)

ais_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv("data/raw/ais/extracted/AIS_2022_03_31.csv")
)

inspect_dataset(ais_df, "AIS VESSEL DATASET", "BaseDateTime")

print("\nReading Port dataset...", flush=True)

ports_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv("data/raw/ports/extracted/Port_Data.csv")
)

inspect_dataset(ports_df, "PORT DATASET")

print("\nALL DATASET INSPECTIONS COMPLETED!", flush=True)

spark.stop()
