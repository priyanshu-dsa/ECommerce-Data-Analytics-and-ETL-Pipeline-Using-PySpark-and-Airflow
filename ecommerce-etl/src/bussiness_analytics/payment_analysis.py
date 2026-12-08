from pyspark.sql import SparkSession
from pyspark.sql.functions import (sum,count,round,avg)
spark = SparkSession.builder \
    .appName("Payment Type Analysis") \
    .master("local[*]") \
    .getOrCreate()

# Load Order Payments from HDFS
payments_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/order_payments"
)

# Display data
payments_df.show(5)

# Check schema
payments_df.printSchema()

#Calculate revenue by payment type

payment_analysis_df=payments_df.groupBy("payment_type").agg(\
                  round(sum("payment_value"),2).alias("total_revenue"),
                  count("order_id").alias("total_payments"),
                  round(avg("payment_value"),2).alias("average_payment")
).orderBy("total_revenue")

payment_analysis_df.show()


payment_analysis_df.write \
    .mode("overwrite") \
    .parquet("hdfs://localhost:9000/ecommerce/analytics/payment_analysis")