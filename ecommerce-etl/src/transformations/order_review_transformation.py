from spark_session import spark
from pyspark.sql.functions import *

path = "hdfs://localhost:9000/ecommerce/raw/olist_order_reviews_dataset.csv"

df = spark.read \
    .option("header", True) \
    .option("multiLine", True) \
    .option("quote", '"') \
    .option("escape", '"') \
    .csv(path)

print("Total Rows:", df.count())
print("Total Columns:", len(df.columns))

df.printSchema()

df.show(10, truncate=False)

#Invalid review IDs

invalid_ids = df.filter(
    ~col("review_id").rlike("^[0-9a-fA-F]{32}$")
)

print("Invalid Review IDs:", invalid_ids.count())


#
print("Total Rows:", df.count())
print("Total Columns:", len(df.columns))

print("Duplicate Rows:",
      df.count() - df.dropDuplicates().count())

df.groupBy("review_score") \
  .count() \
  .orderBy("review_score") \
  .show()


df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df.columns
]).show()


#: Convert data types



df = df.withColumn(
    "review_score",
    col("review_score").cast("int")
)

df = df.withColumn(
    "review_creation_date",
    to_timestamp("review_creation_date", "yyyy-MM-dd HH:mm:ss")
)

df = df.withColumn(
    "review_answer_timestamp",
    to_timestamp("review_answer_timestamp", "yyyy-MM-dd HH:mm:ss")
)

df.printSchema()

output_path = "hdfs://localhost:9000/ecommerce/processed/reviews"

df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Reviews dataset saved successfully!")