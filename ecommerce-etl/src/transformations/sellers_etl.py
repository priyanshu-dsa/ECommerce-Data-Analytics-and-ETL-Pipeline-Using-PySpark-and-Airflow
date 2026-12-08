from spark_session import spark

path= "hdfs://localhost:9000/ecommerce/processed/sellers"

df = spark.read.parquet(path)

df.printSchema()
print("total Count",df.count())
df.show()