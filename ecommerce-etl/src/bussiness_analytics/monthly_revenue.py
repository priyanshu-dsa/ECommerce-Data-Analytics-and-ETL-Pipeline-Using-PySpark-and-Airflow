from pyspark.sql import SparkSession
from pyspark.sql.functions import (sum,date_format,countDistinct,round)

spark = SparkSession.builder.\
                        appName("Montlhly revenue Analytics").\
                        master("local[*]").\
                        getOrCreate()
print("spark Session Created Successfully")


orders_df= spark.read.parquet("hdfs://localhost:9000/ecommerce/processed/orders")

orders_df.show(5)
orders_df.printSchema()

payments_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/order_payments"
)

payments_df.show(5)
payments_df.printSchema()

#Join Orders and Order Payments

joined_df = payments_df.join(orders_df,on="order_id",how="inner")

joined_df.show(5)

print("total joined recodrs",joined_df.count())

#Calculate monthly revenue

monthly_revenue_df = joined_df.groupby(
                         date_format("order_purchase_timestamp","yyyy-MM").alias("month")

                         ).agg(
                             round(sum("payment_value"),2).alias("total_revenue"),
                             countDistinct("order_id").alias("total_orders")
                         ).orderBy("month")

monthly_revenue_df.show(30)

#validate the total revenue


# Total payment amount after joining
joined_df.agg(
    round(sum("payment_value"), 2).alias("joined_total")
).show()

# Total monthly revenue
monthly_revenue_df.agg(
    round(sum("total_revenue"), 2).alias("monthly_total")
).show()

monthly_revenue_df.write \
    .mode("overwrite") \
    .parquet("hdfs://localhost:9000/ecommerce/analytics/monthly_revenue")

#verification

# Read saved data from HDFS
saved_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/analytics/monthly_revenue"
)

saved_df.show()
saved_df.printSchema()

print("Total months:", saved_df.count())