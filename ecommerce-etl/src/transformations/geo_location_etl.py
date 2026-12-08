from spark_session import spark

output_path = "hdfs://localhost:9000/ecommerce/processed/geo_locations"

order_output= spark.read.parquet(output_path)

order_output.printSchema()

order_output.show(20,truncate=True)

print("total orders",order_output.count())