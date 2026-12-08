from spark_session import spark
from pyspark.sql.functions import *
input = "hdfs://localhost:9000/ecommerce/raw/olist_order_reviews_dataset.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(input)
'''
df.printSchema()
df.show(5, truncate=False)

print("Total Rows:", df.count())
print("Total Columns:", len(df.columns))


df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df.columns
]).show()

df.groupBy("review_id") \
  .count() \
  .filter(col("count") > 1) \
  .show()
'''
#Investigate malformed record
df.filter(
    ~col("review_id").rlike("^[0-9a-f]{32}$")
).select(
    "review_id", "order_id", "review_score"
).show(20, truncate=False)
