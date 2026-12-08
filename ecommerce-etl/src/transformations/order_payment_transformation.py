from spark_session import spark
from pyspark.sql.functions import *
from pyspark.sql.window import Window
input_file = "hdfs://localhost:9000/ecommerce/raw/olist_order_payments_dataset.csv"

df = spark.read\
             .option("header",True)\
             .option("inferSchema",True)\
             .csv(input_file)

df.printSchema()

print(df.count())
df.show(5,truncate =True)

#Check NULL values
df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()

#Check duplicate records
print(df.count() -df.dropDuplicates().count())

#Check payment types distribution

df.groupby("payment_type")\
           .count()\
           .orderBy(col("count").desc())\
           .show()
           
#Inspect not_defined records
df.filter(col("payment_type")== "not_defined").show(truncate=False)

#Check payment_value validity
df.filter(col("payment_value")<=0).show()

#Check negative payment installments

df.filter(col("payment_installments")<=0).show()
#Check payment_sequential
print(df.filter(col("payment_sequential")<=0).count())
#Check payment value statistics
df.select(
    "payment_value"
).describe().show()
df.orderBy(col("payment_value").desc()).show()

#Check payment installment distribution
df.groupby("payment_installments")\
 .count()\
 .orderBy(col("payment_installments").desc())\
  .show()

#Check complete installment distribution
df.groupBy("payment_installments") \
  .count() \
  .orderBy(col("payment_installments").asc()) \
  .show(30)

#4: Check payment sequence distribution
df.groupBy("payment_sequential") \
    .count() \
    .orderBy(col("payment_sequential").asc()) \
    .show(30)
    
#Check empty strings
df.filter(col("order_id")=="").count()

print(df.filter(
    col("order_id").rlike("^\\s*$")
).count())

print(df.groupBy(
    "order_id",
    "payment_sequential"
).count().filter(
    col("count") > 1
).count())
#Count orders with multiple payment records
print(df.groupBy("order_id") \
    .count() \
    .filter(col("count") > 1) \
    .count())

#Inspect multiple payment records

w = Window.partitionBy("order_id")

df.withColumn("payment_count",count("*").over(w)).filter(col("payment_count")>1).orderBy("order_id","payment_sequential").show(20,truncate=False)
#Verify total payment amount per order

df.groupby("order_id")\
         .agg(
             sum(col("payment_value")).alias("total_payment"))\
             .orderBy(col("total_payment").desc())\
             .show(10,truncate=True)


#Verify multiple payments aggregation
df.filter(
    col("order_id") == "0016dfedd97fc2950e388d2971d718c7"
).agg(
    sum("payment_value").alias("total_payment")
).show()


print(df.select("order_id").distinct().count())
df.select(
    min("payment_value").alias("min_payment"),
    max("payment_value").alias("max_payment")
).show()

#: Check payment value outliers

df.orderBy(col("payment_value").desc())\
           .select("order_id","payment_type","payment_value").show(10,truncate=False)
df.printSchema()
df.select("payment_type").distinct().show(truncate=False)

#Create the cleaned DataFrame

cleaned_df = df.withColumn("order_id",trim(col("order_id"))).withColumn("payment_type",trim(col("payment_type")))
print("Original rows:", df.count())
print("Cleaned rows:", cleaned_df.count())
cleaned_df.write.mode("overwrite").parquet("hdfs://localhost:9000/ecommerce/processed/order_payments")

