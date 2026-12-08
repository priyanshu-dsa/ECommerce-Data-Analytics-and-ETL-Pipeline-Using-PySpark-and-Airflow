from spark_session import spark

output_path = "hdfs://localhost:9000/ecommerce/processed/products"

df = spark.read.parquet(output_path)

df.printSchema()
print( "total Count",df.count())
df.show()