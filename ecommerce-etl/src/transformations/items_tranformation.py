from spark_session import spark
from pyspark.sql.functions import *

items_input_path ="hdfs://localhost:9000/ecommerce/raw/olist_order_items_dataset.csv"

df = spark.read\
              .option("header",True)\
              .option("inferSchema",True)\
              .csv(items_input_path)

df.printSchema()
print("total count",df.count())

df.show(20,truncate=True)

df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()



total_records = df.count()

distinct_records = df.distinct().count()

print("Total Records:", total_records)
print("Distinct Records:", distinct_records)
print("Duplicate Records:", total_records - distinct_records)


#order_item in distribution
df.groupBy("order_item_id")\
          .count()\
          .orderBy("order_item_id")\
          .show()

print(df.filter(
    (col("price") < 0) |
    (col("freight_value") < 0)
).count())

df.select(min("price").alias("minmum_price"),
          max("price").alias("maxmium_price"),
          min("freight_value").alias("Minimum_Freight"),
          max("freight_value").alias("Maximum_Freight")
          ).show()

#Calculate total item value

df.select(
    sum("price").alias("Total_Product_Value"),
    sum("freight_value").alias("Total_Freight_Value")
).show()

#: Check whether order_item_id is sequential within each order


       
df.groupBy("order_id") \
    .agg(
        count("*").alias("total_items"),
        max("order_item_id").alias("max_item_id")
    ) \
    .filter(col("total_items") != col("max_item_id")) \
    .show(30, truncate=False)

#total amount per order
order_summary =df.groupBy("order_id") \
    .agg(
        sum("price").alias("total_price"),
        sum("freight_value").alias("total_freight")
    ) \
    .withColumn(
        "total_amount",
        round(col("total_price") + col("total_freight"),2)
    ) 

order_summary.show(10,truncate=True)

print("Total Order Items:", df.count())
print("Unique Orders:", df.select("order_id").distinct().count())


output_path = "hdfs://localhost:9000/ecommerce/processed/order_items"

df.write.mode("overwrite").parquet(output_path)

print("Order Item data Saved Sucessfully")