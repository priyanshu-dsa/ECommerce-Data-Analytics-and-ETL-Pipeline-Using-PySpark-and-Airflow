from spark_session import spark 
from pyspark.sql.functions import *
import builtins
order_path = "hdfs://localhost:9000/ecommerce/raw/olist_orders_dataset.csv"

df = spark.read\
               .option("inferSchema",True)\
               .option("header",True)\
               .csv(order_path)

df.printSchema()

print("total  count",df.count())

df.show(10,truncate=False)

#checkiing null

df.select([ sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()
#order status distribution

df.groupBy(col("order_status")).count().orderBy(col("count").desc()).show()
#check nulls by order status

print(df.filter(
    (col("order_status")=="delivered") & (col("order_delivered_customer_date").isNull())
).count())

df.filter(
        (col("order_status")=="delivered") & 
        (col("order_delivered_customer_date").isNull())).show()

#Check duplicate orders
print("total order",df.count())
print("unique order",df.select("order_id").distinct().count())

#check duplicate records

print("total_records",df.count())
print("Unique_record",df.distinct().count())

#check timestap consistency 
print(df.filter((col("order_approved_at"))<col("order_purchase_timestamp")).count())

#Check carrier dispatch timestamp

print(
    df.filter(
        col("order_delivered_carrier_date") <
        col("order_approved_at")
    ).count()
)

#now we have to print that

df.filter(
         (col("order_delivered_carrier_date")<col("order_approved_at")))\
            .select("order_id","order_status","order_delivered_carrier_date","order_approved_at")\
            .show(20)

print(
    df.filter(
        col("order_delivered_carrier_date") >
        col("order_delivered_customer_date")
    ).count()
)

print(
    df.filter(
        col("order_delivered_customer_date") >
        col("order_estimated_delivery_date")
    ).count()
)

total_orders = df.filter(
    col("order_delivered_customer_date").isNotNull()
).count()

late_orders = df.filter(
    col("order_delivered_customer_date") >
    col("order_estimated_delivery_date")
).count()

print("Total Delivered Orders:", total_orders)
print("Late Orders:", late_orders)
late_percentage = (late_orders / total_orders) * 100

print(
    "Late Delivery Percentage:",
    builtins.round(late_percentage, 2),
    "%"
)

#Calculate on-time deliveries
on_time_orders = df.filter(
    col("order_delivered_customer_date") <=
    col("order_estimated_delivery_date")
).count()

print("On-Time Orders:", on_time_orders)

#Calculate on-time percentage
on_time_percentage = (on_time_orders / total_orders) * 100

print(
    "On-Time Delivery Percentage:",
    builtins.round(on_time_percentage, 2),
    "%"
)


#Check delivery date before purchase date

print(
    df.filter(
        col("order_delivered_customer_date") <
        col("order_purchase_timestamp")
    ).count()
)


#Calculate delivery duration
df = df.withColumn("delivery_days",datediff(col("order_delivered_customer_date"),col("order_purchase_timestamp")))

df.select( "order_id",
    "order_purchase_timestamp",
    "order_delivered_customer_date",
    "delivery_days").show(10,truncate=False)
    

#Find average delivery time
print(
    "Average Delivery Days:",
    df.select(
        avg("delivery_days")
        ).first()[0]
)

#Find minimum and maximum delivery time
df.select(
    min("delivery_days").alias("Minimum_Days"),
    max("delivery_days").alias("Maximum_Days")
).show()


#Find the order that took 210 days
df.filter(
    col("delivery_days") == 210
).select(
    "order_id",
    "order_status",
    "order_purchase_timestamp",
    "order_delivered_customer_date",
    "delivery_days"
).show(truncate=False)

#Check whether delivery_days contains negative values
print("negative values", df.filter(col("delivery_days")<0).count())

#write in hdfs

output_path = "hdfs://localhost:9000/ecommerce/processed/orders"

df.write.mode("overwrite").parquet(output_path)

print("Orders data saved successfully!")

