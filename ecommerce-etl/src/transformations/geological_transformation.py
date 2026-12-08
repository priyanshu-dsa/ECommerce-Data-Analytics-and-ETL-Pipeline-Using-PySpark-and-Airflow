from spark_session import spark
from pyspark.sql.functions import *
path = "hdfs://localhost:9000/ecommerce/raw/olist_geolocation_dataset.csv"

df = spark.read\
                .option("header",True)\
                .option("inferSchema",True)\
                .csv(path)
df.printSchema()

df.show(5,truncate=False)

print("Total Rows:", df.count())
print("Total Columns:", len(df.columns))

#null value
df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()

#Check exact duplicate records.
df=df.dropDuplicates()
print(df.count())
print(df.distinct().count())

output = "hdfs://localhost:9000/ecommerce/processed/geo_locations"

df.write\
        .mode("overwrite")\
        .parquet(output)