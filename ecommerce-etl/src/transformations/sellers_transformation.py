from spark_session import spark
from pyspark.sql.functions import *

input = "hdfs://localhost:9000/ecommerce/raw/olist_sellers_dataset.csv"

df = spark.read\
             .option("header",True)\
             .option("inferSchema",True)\
             .csv(input)
df.printSchema()

#total recodes , columns
print("Total rows",df.count())
print("Total_columns",df.count())

# null elemnents
df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()

#Check duplicate seller IDs.
df.groupBy("seller_id")\
           .count()\
           .filter(col("count")>1).show()

output ="hdfs://localhost:9000/ecommerce/processed/sellers"

df.write.parquet(output)           