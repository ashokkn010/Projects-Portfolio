
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("MaritimeDataCleaning")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ais_path = "data/raw/ais/extracted/AIS_2022_03_31.csv"
ports_path = "data/raw/ports/extracted/Port_Data.csv"

ais_output = "data/processed/ais_parquet"
ports_output = "data/processed/ports_parquet"

print("\n========== AIS DATA CLEANING ==========")

ais = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(ais_path)
)

ais_before = ais.count()
print("Original AIS records:", ais_before)

# Clean blank string values
for column in ais.columns:
    ais = ais.withColumn(
        column,
        F.when(
            F.trim(F.col(column)) == "",
            None
        ).otherwise(F.trim(F.col(column)))
    )

# Convert numeric columns
numeric_types = {
    "LAT": "double",
    "LON": "double",
    "SOG": "double",
    "COG": "double",
    "Heading": "double",
    "VesselType": "double",
    "Status": "double",
    "Length": "double",
    "Width": "double",
    "Draft": "double",
    "Cargo": "double"
}

for column, data_type in numeric_types.items():
    ais = ais.withColumn(
        column,
        F.col(column).cast(data_type)
    )

# Convert timestamp
ais = ais.withColumn(
    "BaseDateTime",
    F.to_timestamp("BaseDateTime", "yyyy-MM-dd'T'HH:mm:ss")
)

# Normalize course
ais = ais.withColumn(
    "COG",
    F.when(
        (F.col("COG") < 0) | (F.col("COG") > 360),
        None
    ).when(
        F.col("COG") == 360,
        0.0
    ).otherwise(F.col("COG"))
)

# Remove only completely identical records
ais = ais.dropDuplicates()

ais_after = ais.count()

print("AIS records after exact duplicate removal:", ais_after)
print("Exact duplicate rows removed:", ais_before - ais_after)

# Preserve repeated vessel-time records and identify them
window_spec = Window.partitionBy("MMSI", "BaseDateTime")

ais = ais.withColumn(
    "records_same_mmsi_timestamp",
    F.count("*").over(window_spec)
)

print("\nRepeated MMSI-timestamp groups after cleaning:")

ais.filter(
    F.col("records_same_mmsi_timestamp") > 1
).select(
    "MMSI",
    "BaseDateTime",
    "records_same_mmsi_timestamp"
).distinct().count()

repeated_groups = (
    ais.filter(F.col("records_same_mmsi_timestamp") > 1)
    .select("MMSI", "BaseDateTime")
    .distinct()
    .count()
)

print("Repeated groups preserved:", repeated_groups)

# Save AIS Parquet
ais.write.mode("overwrite").parquet(ais_output)

print("\nAIS Parquet saved successfully!")

print("\n========== PORT DATA CLEANING ==========")

ports = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(ports_path)
)

ports_before = ports.count()

print("Original port records:", ports_before)

# Remove unnamed index column
if "_c0" in ports.columns:
    ports = ports.drop("_c0")

# Clean blank string values
for column in ports.columns:
    ports = ports.withColumn(
        column,
        F.when(
            F.trim(F.col(column)) == "",
            None
        ).otherwise(F.trim(F.col(column)))
    )

# Treat placeholder UN Codes as missing
ports = ports.withColumn(
    "UN Code",
    F.when(
        F.col("UN Code").isin("-", ""),
        None
    ).otherwise(F.col("UN Code"))
)

# Convert port activity columns
port_numeric_columns = [
    "Vessels in Port",
    "Departures(Last 24 Hours)",
    "Arrivals(Last 24 Hours)",
    "Expected Arrivals"
]

for column in port_numeric_columns:
    ports = ports.withColumn(
        column,
        F.col(column).cast("integer")
    )

# Preserve all port records
ports_after = ports.count()

print("Port records after cleaning:", ports_after)
print("Port records removed:", ports_before - ports_after)

# Save Port Parquet
ports.write.mode("overwrite").parquet(ports_output)

print("\nPort Parquet saved successfully!")

print("\n========== CLEANING SUMMARY ==========")

print("AIS records:", ais_after)
print("Port records:", ports_after)

print("\nAIS output:", ais_output)
print("Port output:", ports_output)

print("\nDATA CLEANING COMPLETED SUCCESSFULLY!")

spark.stop()

