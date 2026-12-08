
from spark_session import spark
output_path = "hdfs://localhost:9000/ecommerce/processed/customers"
cleaned_df = spark.read.parquet(output_path)

print("total_records",cleaned_df.count())

cleaned_df.printSchema()

cleaned_df.show(5, truncate=False)


print("Original Records:", 99441)
print("Cleaned Records:", cleaned_df.count())

print("Data Validation:",
      "PASS" if cleaned_df.count() == 99441 else "FAIL")
input("Press Enter to close Spark session")

