from spark_session import spark

output_file = "hdfs://localhost:9000/ecommerce/processed/order_payments"

output = spark.read.parquet(output_file)

output.printSchema()
output.show()