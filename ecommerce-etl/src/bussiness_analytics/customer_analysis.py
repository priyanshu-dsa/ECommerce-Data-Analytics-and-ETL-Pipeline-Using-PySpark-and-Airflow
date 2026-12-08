from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.functions import countDistinct


spark = SparkSession.builder \
    .appName("Customer Analysis") \
    .getOrCreate()

customers_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/customers"
)

customers_df.show(5)
customers_df.printSchema()
print("Total customers:", customers_df.count())


print("Total Customer Records:", customers_df.count())

print(
    "Total Unique Customers:",
    customers_df.select("customer_unique_id").distinct().count()
)

print(
    "Additional Customer Records:",
    customers_df.count() -
    customers_df.select("customer_unique_id").distinct().count()
)

# Groups customers by state, counts distinct customers in each state, and sorts states by customer count in descending order.

state_customers = customers_df.groupBy("customer_state") \
    .agg(
        countDistinct("customer_unique_id").alias("total_customers")
    ) \
    .orderBy(col("total_customers").desc())

state_customers.show(30)

# Groups customers by city, counts distinct customers, and sorts cities by customer count in descending order.

city_customers = customers_df.groupBy("customer_city") \
    .agg(
        countDistinct("customer_unique_id").alias("total_customers")
    ) \
    .orderBy(col("total_customers").desc())

city_customers.show(20, truncate=False)

# Load processed orders data from HDFS for customer purchase frequency analysis.

orders_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/orders"
)

orders_df.show(5)


# Joins customers and orders using customer_id to identify the actual customer for each order.

customer_orders = customers_df.select(
    "customer_id", "customer_unique_id"
).join(
    orders_df.select("customer_id", "order_id"),
    on="customer_id",
    how="inner"
)

# Groups orders by unique customer and counts the total orders placed by each customer.

customer_order_count = customer_orders.groupBy("customer_unique_id") \
    .agg(
        count("order_id").alias("total_orders")
    ) \
    .orderBy(col("total_orders").desc())

customer_order_count.show(20)

customer_orders.show(5)


# Separates one-time and repeat customers and counts customers in each category.

customer_type = customer_order_count.withColumn(
    "customer_type",
    when(col("total_orders") == 1, "One-Time Customer")
    .otherwise("Repeat Customer")
)

customer_type.groupBy("customer_type") \
    .count() \
    .show()

# Prepares and saves customer analytics datasets in HDFS for graphical visualization.

customer_type_summary = customer_type.groupBy("customer_type") \
    .count()

state_customers.write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/customer_analysis/state_customers"
)

city_customers.limit(10).write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/customer_analysis/top_cities"
)

customer_type_summary.write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/customer_analysis/customer_type"
)

customer_order_count.limit(10).write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/customer_analysis/top_customers"
)

print("Customer analytics datasets saved successfully!")