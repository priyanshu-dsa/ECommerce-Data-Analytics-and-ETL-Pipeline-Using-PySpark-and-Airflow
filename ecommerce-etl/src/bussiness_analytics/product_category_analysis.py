from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum, count, countDistinct,
    avg, round, coalesce, lit,col
)

spark = SparkSession.builder \
    .appName("Product Category Analysis") \
    .master("local[*]") \
    .getOrCreate()

# Load Order Items
order_items_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/order_items"
)

order_items_df.show(5)
order_items_df.printSchema()

# Load Products from HDFS
products_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/products"
)

products_df.show(5)
products_df.printSchema()


# Load category translation from HDFS
translation_df = spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/processed/category_translation"
)

translation_df.show(5)
translation_df.printSchema()

# Join Order Items with Products
items_products_df = order_items_df.join(
    products_df,
    on="product_id",
    how="inner"
)

items_products_df.show(5)

print("Total joined records:", items_products_df.count())

# Join with category translation
final_df = items_products_df.join(
    translation_df,
    on="product_category_name",
    how="left"
)

final_df.select(
    "product_id",
    "product_category_name",
    "product_category_name_english",
    "price"
).show(10, truncate=False)

print("Total final records:", final_df.count())

#Repalce Null Category names with uknown

final_df = final_df.withColumn("category",coalesce(final_df["product_category_name_english"],lit("unknown")))

#calculate category_wise bussiness metrics

category_revenue_df = final_df.groupBy("category").agg(
                   round(sum("price"),2).alias("total_revenue"),
                   count("*").alias("items_sold"),
                   countDistinct("product_id").alias("unique_products"),
                   round(avg("price"),2).alias("average_price")
).orderBy(
    "total_revenue",ascending=False
)

category_revenue_df.show(10,truncate=False)



#Top 10 categories by number of items sold.

category_sales_df = category_revenue_df.orderBy(
    col("items_sold").desc()
)

category_sales_df.show(10, truncate=False)


#Top 10 products by revenue

product_revenue_df = final_df.groupBy(
    "product_id"
).agg(
    round(sum("price"), 2).alias("total_revenue"),
    count("*").alias("items_sold"),
    round(avg("price"), 2).alias("average_price")
).orderBy(
    col("total_revenue").desc()
)

product_revenue_df.show(10, truncate=False)

#
#dentify actual product categories
product_details_df = product_revenue_df.join(
    products_df.select(
        "product_id",
        "product_category_name"
    ),
    on="product_id",
    how="left"
)

product_details_df.show(10, truncate=False)

#Sort after joining
product_details_df = product_details_df.orderBy(
    col("total_revenue").desc()
)

product_details_df.show(10, truncate=False)
#Convert category names into English
product_details_english_df = product_details_df.join(
    translation_df,
    product_details_df["product_category_name"] == translation_df["product_category_name"],
    "left"
).select(
    "product_id",
    "total_revenue",
    "items_sold",
    "average_price",
    "product_category_name_english"
)

product_details_english_df.show(10, truncate=False)

#Sort after the translation join
product_details_english_df = product_details_english_df.orderBy(
    col("total_revenue").desc()
)

product_details_english_df.show(10, truncate=False)


#Seller-wise revenue analysis
seller_revenue_df = final_df.groupBy(
    "seller_id"
).agg(
    round(sum("price"), 2).alias("total_revenue"),
    count("*").alias("items_sold"),
    countDistinct("product_id").alias("unique_products"),
    round(avg("price"), 2).alias("average_price")
).orderBy(
    col("total_revenue").desc()
)

seller_revenue_df.show(10, truncate=False)

#: Execute the seller analysis

seller_revenue_df=final_df.groupBy("seller_id").agg(
    round(sum("price"),2).alias("total_revenue"),
    count("*").alias("items_sold"),
    countDistinct("product_id").alias("unique_products"),
    round(avg("price"),2).alias("average_price")
).orderBy(col("total_revenue").desc()
)
seller_revenue_df.show(10, truncate=False)

seller_revenue_df.write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/seller_revenue"
 
)

spark.read.parquet(
    "hdfs://localhost:9000/ecommerce/analytics/seller_revenue"
).show(5, truncate=False)


seller_revenue_df.show(10, truncate=False)
# Save category-wise analysis to HDFS
category_revenue_df.write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/product_category_analysis/category_metrics"
)

# Save product-wise analysis to HDFS
product_details_english_df.write.mode("overwrite").parquet(
    "hdfs://localhost:9000/ecommerce/analytics/product_category_analysis/product_metrics"
)

print("Product category analysis saved successfully!")