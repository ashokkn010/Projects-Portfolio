
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, when

spark = (
    SparkSession.builder
    .appName("ValidateRouteAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

base_path = "data/processed/analytics"

datasets = {
    "Route Segments": (
        base_path + "/route_segments",
        ["MMSI", "Segment_Start_Time", "Segment_End_Time",
         "Distance_KM", "Calculated_Speed_Knots"]
    ),
    "Vessel Route Summary": (
        base_path + "/vessel_route_summary",
        ["MMSI", "AIS_Observations",
         "Total_Observed_Distance_KM"]
    ),
    "Route Regional Activity": (
        base_path + "/route_regional_activity",
        ["Latitude_Region_Start", "Longitude_Region_Start",
         "Route_Segments", "Total_Distance_KM", "Unique_Vessels"]
    )
}

report = []
overall_status = True

for name, (path, required_columns) in datasets.items():
    print("\n========== " + name.upper() + " ==========")
    report.append("\n========== " + name.upper() + " ==========")

    try:
        df = spark.read.parquet(path)
        total_records = df.count()

        print("Total records:", total_records)
        print("Schema:")
        df.printSchema()
        print("Sample records:")
        df.show(10, truncate=False)

        report.append("Total records: " + str(total_records))
        report.append("Schema:\n" + df.schema.treeString())

        for record in df.limit(10).collect():
            report.append(str(record))

        missing_columns = [
            field for field in required_columns
            if field not in df.columns
        ]

        if missing_columns:
            overall_status = False
            message = "Missing columns: " + str(missing_columns)
            print(message)
            report.append(message)
            continue

        null_checks = df.agg(*[
            spark_sum(
                when(col(field).isNull(), 1).otherwise(0)
            ).alias(field)
            for field in required_columns
        ]).first().asDict()

        print("Required column null counts:", null_checks)
        report.append("Required column null counts: " + str(null_checks))

        if total_records == 0 or any(
            value is not None and value > 0
            for value in null_checks.values()
        ):
            overall_status = False

        if name == "Route Segments":
            negative_distances = df.filter(
                col("Distance_KM") < 0
            ).count()

            invalid_intervals = df.filter(
                col("Elapsed_Seconds") <= 0
            ).count()

            outlier_segments = df.filter(
                col("Is_Speed_Outlier") == 1
            ).count()

            print("Negative distances:", negative_distances)
            print("Invalid time intervals:", invalid_intervals)
            print("Speed outlier segments:", outlier_segments)

            report.append("Negative distances: " + str(negative_distances))
            report.append("Invalid time intervals: " + str(invalid_intervals))
            report.append("Speed outlier segments: " + str(outlier_segments))

            if negative_distances > 0 or invalid_intervals > 0:
                overall_status = False

        elif name == "Vessel Route Summary":
            negative_total_distance = df.filter(
                col("Total_Observed_Distance_KM") < 0
            ).count()

            print("Negative vessel distances:", negative_total_distance)
            report.append(
                "Negative vessel distances: " + str(negative_total_distance)
            )

            if negative_total_distance > 0:
                overall_status = False

        elif name == "Route Regional Activity":
            negative_total_distance = df.filter(
                col("Total_Distance_KM") < 0
            ).count()

            print("Negative regional distances:", negative_total_distance)
            report.append(
                "Negative regional distances: " + str(negative_total_distance)
            )

            if negative_total_distance > 0:
                overall_status = False

    except Exception as e:
        overall_status = False
        message = "VALIDATION ERROR: " + str(e)
        print(message)
        report.append(message)

report.append("\n========== FINAL VALIDATION ==========")

if overall_status:
    final_message = "ALL THREE ROUTE ANALYTICS DATASETS VALIDATED SUCCESSFULLY!"
else:
    final_message = "VALIDATION REQUIRES REVIEW"

print("\n" + final_message)
report.append(final_message)

with open(
    "reports/route_analytics_validation.txt",
    "w",
    encoding="utf-8"
) as file:
    file.write("\n".join(report))

print("Report saved to reports/route_analytics_validation.txt")

spark.stop()
