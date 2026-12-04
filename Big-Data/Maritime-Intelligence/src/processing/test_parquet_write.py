
import os
from pyspark.sql import SparkSession

os.makedirs("spark-temp", exist_ok=True)

spark = (
    SparkSession.builder
    .appName("ParquetWriteTest")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.local.dir", "C:/MaritimeIntelligence/spark-temp")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

data = [
    (101, "VESSEL_A", 12.5),
    (102, "VESSEL_B", 15.2),
    (103, "VESSEL_C", 9.8)
]

columns = ["MMSI", "VesselName", "SOG"]

df = spark.createDataFrame(data, columns)

output_path = "data/processed/parquet_test"

df.write.mode("overwrite").parquet(output_path)

result = spark.read.parquet(output_path)

print("Parquet write test successful!")
result.show()
print("Records:", result.count())

spark.stop()

