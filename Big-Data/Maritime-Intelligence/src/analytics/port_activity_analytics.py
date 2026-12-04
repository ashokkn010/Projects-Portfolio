
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("MaritimePortActivityAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ports_path = "data/processed/ports_parquet"
output_path = "data/processed/analytics"

ports = spark.read.parquet(ports_path)

print("========== PORT ACTIVITY ANALYTICS ==========")
print("Total port records:", ports.count())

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

port_activity = ports.select(
    "Country",
    "Port Name",
    "UN Code",
    "Type",
    "Area Global",
    "Vessels_In_Port",
    "Recent_Arrivals",
    "Recent_Departures",
    "Expected_Arrivals"
).withColumn(
    "Total_Recent_Movements",
    F.coalesce(F.col("Recent_Arrivals"), F.lit(0.0))
    + F.coalesce(F.col("Recent_Departures"), F.lit(0.0))
).withColumn(
    "Net_Recent_Activity",
    F.coalesce(F.col("Recent_Arrivals"), F.lit(0.0))
    - F.coalesce(F.col("Recent_Departures"), F.lit(0.0))
).withColumn(
    "Estimated_Port_Pressure",
    F.coalesce(F.col("Vessels_In_Port"), F.lit(0.0))
    + F.coalesce(F.col("Expected_Arrivals"), F.lit(0.0))
)

port_activity.write.mode("overwrite").parquet(
    output_path + "/port_activity_summary"
)

print("\nTop 20 ports by vessels in port:")
port_activity.orderBy(
    F.desc_nulls_last("Vessels_In_Port")
).show(20, truncate=False)

country_activity = port_activity.groupBy("Country").agg(
    F.countDistinct("Port Name").alias("Total_Ports"),
    F.sum("Vessels_In_Port").alias("Total_Vessels_In_Port"),
    F.sum("Recent_Arrivals").alias("Total_Arrivals"),
    F.sum("Recent_Departures").alias("Total_Departures"),
    F.sum("Expected_Arrivals").alias("Total_Expected_Arrivals")
).orderBy(F.desc("Total_Vessels_In_Port"))

country_activity.write.mode("overwrite").parquet(
    output_path + "/country_activity_summary"
)

print("\nCountry-wise port activity:")
country_activity.show(30, truncate=False)

port_type_activity = port_activity.groupBy("Type").agg(
    F.count("*").alias("Total_Port_Records"),
    F.sum("Vessels_In_Port").alias("Total_Vessels_In_Port"),
    F.sum("Recent_Arrivals").alias("Total_Arrivals"),
    F.sum("Recent_Departures").alias("Total_Departures")
).orderBy(F.desc("Total_Vessels_In_Port"))

port_type_activity.write.mode("overwrite").parquet(
    output_path + "/port_type_summary"
)

print("\nPort type activity:")
port_type_activity.show(30, truncate=False)

busiest_ports = port_activity.orderBy(
    F.desc_nulls_last("Estimated_Port_Pressure")
).limit(20)

busiest_ports.write.mode("overwrite").parquet(
    output_path + "/busiest_ports"
)

print("\nTop 20 ports by estimated port pressure:")
busiest_ports.show(20, truncate=False)

print("\nPORT ANALYTICS OUTPUTS:")
print(output_path + "/port_activity_summary")
print(output_path + "/country_activity_summary")
print(output_path + "/port_type_summary")
print(output_path + "/busiest_ports")

print("\nPORT ACTIVITY ANALYTICS COMPLETED SUCCESSFULLY!")

spark.stop()