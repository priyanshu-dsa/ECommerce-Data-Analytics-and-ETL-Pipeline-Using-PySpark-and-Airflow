from spark_session import spark
from pyspark.sql.functions import *

input = "hdfs://localhost:9000/ecommerce/raw/product_category_name_translation.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(input)

df.printSchema()
df.show(5, truncate=False)

print("Total Rows:", df.count())
print("Total Columns:", len(df.columns))

df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df.columns
]).show()

df.groupBy("product_category_name") \
  .count() \
  .filter(col("count") > 1) \
  .show()

output = "hdfs://localhost:9000/ecommerce/processed/category_translation"

df.write \
    .mode("overwrite") \
    .parquet(output)