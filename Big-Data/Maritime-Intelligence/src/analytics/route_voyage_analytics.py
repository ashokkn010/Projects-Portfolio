
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lag, radians, sin, cos, asin, sqrt, lit,
    least, greatest, unix_timestamp, when, count, countDistinct,
    sum as spark_sum, avg, min as spark_min,
    max as spark_max, floor, first
)
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("RouteVoyageAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ais_path = "data/processed/ais_parquet"
output_path = "data/processed/analytics"

ais = (
    spark.read.parquet(ais_path)
    .filter(
        col("MMSI").isNotNull()
        & col("BaseDateTime").isNotNull()
        & col("LAT").isNotNull()
        & col("LON").isNotNull()
        & col("LAT").between(-90, 90)
        & col("LON").between(-180, 180)
    )
    .select("MMSI", "BaseDateTime", "LAT", "LON", "SOG")
)

vessel_window = Window.partitionBy("MMSI").orderBy("BaseDateTime")

ordered = (
    ais
    .withColumn("Previous_LAT", lag("LAT").over(vessel_window))
    .withColumn("Previous_LON", lag("LON").over(vessel_window))
    .withColumn("Previous_Time", lag("BaseDateTime").over(vessel_window))
    .withColumn("Elapsed_Seconds",
                unix_timestamp("BaseDateTime") -
                unix_timestamp("Previous_Time"))
)

lat1 = radians(col("Previous_LAT"))
lat2 = radians(col("LAT"))
lon1 = radians(col("Previous_LON"))
lon2 = radians(col("LON"))

a = (
    sin((lat2 - lat1) / 2) ** 2
    + cos(lat1) * cos(lat2) * sin((lon2 - lon1) / 2) ** 2
)

segments = (
    ordered
    .filter(
        col("Previous_Time").isNotNull()
        & (col("Elapsed_Seconds") > 0)
    )
    .withColumn(
        "Haversine_A",
        least(greatest(a, lit(0.0)), lit(1.0))
    )
    .withColumn(
        "Distance_KM",
        2 * lit(6371.0) * asin(sqrt(col("Haversine_A")))
    )
    .withColumn(
        "Calculated_Speed_Knots",
        col("Distance_KM") * 3600 / col("Elapsed_Seconds") / 1.852
    )
    .withColumn(
        "Is_Speed_Outlier",
        when(col("Calculated_Speed_Knots") > 60, 1).otherwise(0)
    )
    .withColumn(
        "Valid_Distance_KM",
        when(col("Is_Speed_Outlier") == 0, col("Distance_KM"))
        .otherwise(0.0)
    )
    .withColumn(
        "Valid_Elapsed_Seconds",
        when(col("Is_Speed_Outlier") == 0, col("Elapsed_Seconds"))
        .otherwise(0)
    )
    .select(
        "MMSI",
        col("Previous_Time").alias("Segment_Start_Time"),
        col("BaseDateTime").alias("Segment_End_Time"),
        col("Previous_LAT").alias("Start_LAT"),
        col("Previous_LON").alias("Start_LON"),
        col("LAT").alias("End_LAT"),
        col("LON").alias("End_LON"),
        "Elapsed_Seconds",
        "Distance_KM",
        "Calculated_Speed_Knots",
        "Is_Speed_Outlier",
        "Valid_Distance_KM",
        "Valid_Elapsed_Seconds"
    )
)

segments.write.mode("overwrite").parquet(
    output_path + "/route_segments"
)

segment_summary = (
    segments
    .groupBy("MMSI")
    .agg(
        count("*").alias("Total_Segments"),
        spark_sum("Is_Speed_Outlier").alias("Outlier_Segments"),
        spark_sum(
            when(col("Is_Speed_Outlier") == 0, 1).otherwise(0)
        ).alias("Valid_Segments"),
        spark_sum("Valid_Distance_KM").alias("Total_Observed_Distance_KM"),
        spark_sum("Valid_Elapsed_Seconds").alias("Valid_Movement_Seconds"),
        avg(
            when(col("Is_Speed_Outlier") == 0, col("Calculated_Speed_Knots"))
        ).alias("Average_Segment_Speed_Knots"),
        spark_max("Calculated_Speed_Knots").alias("Maximum_Segment_Speed_Knots"),
        spark_min("Segment_Start_Time").alias("First_Segment_Time"),
        spark_max("Segment_End_Time").alias("Last_Segment_Time")
    )
    .withColumn(
        "Valid_Movement_Hours",
        col("Valid_Movement_Seconds") / 3600
    )
)

point_window = Window.partitionBy("MMSI").orderBy("BaseDateTime")
full_window = point_window.rowsBetween(
    Window.unboundedPreceding,
    Window.unboundedFollowing
)

vessel_observations = (
    ais
    .withColumn("First_LAT", first("LAT").over(full_window))
    .withColumn("First_LON", first("LON").over(full_window))
    .withColumn("Last_LAT", first("LAT", ignorenulls=True).over(
        Window.partitionBy("MMSI").orderBy(col("BaseDateTime").desc())
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    ))
    .withColumn("Last_LON", first("LON", ignorenulls=True).over(
        Window.partitionBy("MMSI").orderBy(col("BaseDateTime").desc())
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    ))
    .groupBy("MMSI")
    .agg(
        count("*").alias("AIS_Observations"),
        spark_min("BaseDateTime").alias("First_Observation_Time"),
        spark_max("BaseDateTime").alias("Last_Observation_Time"),
        first("First_LAT").alias("First_LAT"),
        first("First_LON").alias("First_LON"),
        first("Last_LAT").alias("Last_LAT"),
        first("Last_LON").alias("Last_LON"),
        avg("SOG").alias("Average_Reported_Speed_Knots")
    )
    .withColumn(
        "Observation_Duration_Hours",
        (
            unix_timestamp("Last_Observation_Time")
            - unix_timestamp("First_Observation_Time")
        ) / 3600
    )
)

vessel_summary = (
    vessel_observations
    .join(segment_summary, "MMSI", "left")
    .fillna({
        "Total_Segments": 0,
        "Outlier_Segments": 0,
        "Valid_Segments": 0,
        "Total_Observed_Distance_KM": 0.0,
        "Valid_Movement_Seconds": 0,
        "Valid_Movement_Hours": 0.0
    })
)

vessel_summary.write.mode("overwrite").parquet(
    output_path + "/vessel_route_summary"
)

regional_activity = (
    segments
    .filter(col("Is_Speed_Outlier") == 0)
    .withColumn(
        "Latitude_Region_Start",
        floor(((col("Start_LAT") + col("End_LAT")) / 2) / 5) * 5
    )
    .withColumn(
        "Longitude_Region_Start",
        floor(((col("Start_LON") + col("End_LON")) / 2) / 5) * 5
    )
    .groupBy("Latitude_Region_Start", "Longitude_Region_Start")
    .agg(
        count("*").alias("Route_Segments"),
        spark_sum("Valid_Distance_KM").alias("Total_Distance_KM"),
        countDistinct("MMSI").alias("Unique_Vessels"),
        avg("Calculated_Speed_Knots").alias("Average_Speed_Knots"),
        spark_max("Calculated_Speed_Knots").alias("Maximum_Speed_Knots")
    )
)

regional_activity.write.mode("overwrite").parquet(
    output_path + "/route_regional_activity"
)

print("\n========== ROUTE AND VOYAGE ANALYTICS ==========")
print("Route Segments:", segments.count())
print("Vessel Route Summary:", vessel_summary.count())
print("Regional Route Activity:", regional_activity.count())
print("\nROUTE AND VOYAGE ANALYTICS COMPLETED SUCCESSFULLY!")

spark.stop()
