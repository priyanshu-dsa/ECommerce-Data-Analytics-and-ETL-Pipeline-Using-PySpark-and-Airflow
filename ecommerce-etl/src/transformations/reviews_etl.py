from spark_session import spark

output_path = "hdfs://localhost:9000/ecommerce/processed/reviews"

review_output= spark.read.parquet(output_path)

review_output.printSchema()

review_output.show(20,truncate=True)
