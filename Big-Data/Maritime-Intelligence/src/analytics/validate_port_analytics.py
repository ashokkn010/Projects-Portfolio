
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ValidatePortAnalytics")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

base_path = "data/processed/analytics"

datasets = {
    "Port Activity Summary": base_path + "/port_activity_summary",
    "Country Activity Summary": base_path + "/country_activity_summary",
    "Port Type Summary": base_path + "/port_type_summary",
    "Busiest Ports": base_path + "/busiest_ports"
}

report = []
status = True

for name, path in datasets.items():
    report.append("\n========== " + name.upper() + " ==========")
    print("\n========== " + name.upper() + " ==========")

    try:
        df = spark.read.parquet(path)
        count = df.count()

        schema = df.schema.treeString()

        report.append("Total records: " + str(count))
        report.append("Schema:\n" + schema)

        print("Total records:", count)
        print("Schema:")
        df.printSchema()

        print("Sample records:")
        df.show(15, truncate=False)

        report.append("Sample records:")
        for record in df.limit(15).collect():
            report.append(str(record))

        if count == 0:
            status = False
            report.append("WARNING: Empty dataset")
            print("WARNING: Empty dataset")

    except Exception as e:
        status = False
        report.append("VALIDATION ERROR: " + str(e))
        print("VALIDATION ERROR:", str(e))

report.append("\n========== FINAL VALIDATION ==========")

if status:
    report.append("ALL FOUR PORT ANALYTICS DATASETS VALIDATED SUCCESSFULLY!")
    print("\nALL FOUR PORT ANALYTICS DATASETS VALIDATED SUCCESSFULLY!")
else:
    report.append("VALIDATION REQUIRES REVIEW")
    print("\nVALIDATION REQUIRES REVIEW")

with open("reports/port_analytics_validation.txt", "w", encoding="utf-8") as file:
    file.write("\n".join(report))

print("\nValidation report saved to reports/port_analytics_validation.txt")

spark.stop()
