from spark_session import spark
from pyspark.sql.functions import *

customer_path = "hdfs://localhost:9000/ecommerce/raw/olist_customers_dataset.csv"

df = spark.read \
           .option("header",True)\
           .option("inferSchema",True)\
           .csv(customer_path)
print("Customer Schema:")
df.printSchema()

#df.show(5,truncate=False)
print(df.count())

#to check null 
df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()

# to check duplicates
print("Total Records",df.count())
print("Distinct Records",df.distinct().count())



print("Total Customer IDs:", df.count())

print("Unique Customer IDs:", df.select("customer_id").distinct().count())



#unique Actual customer

print("Total Customer Records:", df.count())

print("Unique Customers:",
      df.select("customer_unique_id").distinct().count())


#find the customer having multiple records

df.groupBy("customer_unique_id")\
         .agg(count("*").alias("record_count"))\
         .filter(col("record_count")>1)\
         .show(20)



# Transformation
#change the type of zip code to string
df=df.withColumn("customer_zip_code_prefix",col("customer_zip_code_prefix").cast("string"))
df.printSchema()
 

#capital letter first name of all city

df = df.withColumn("customer_city",initcap(col("customer_city")))
df.select("customer_city").show(10,truncate=True)

#remove the spaces between the column

df = df.withColumn("customer_city",trim(col("customer_city")))
df.select("customer_city").show(10)

#total states = 27 states
print(df.select("customer_state").distinct().count())

#customer per  state 

df.groupby(col("customer_state"))\
       .count()\
       .orderBy(col("count").desc())\
       .show(100)


df.groupBy("customer_state")\
    .count()\
    .agg(sum(col("count").alias("total_records"))).show()


#Standardize ZIP code length

df =df.withColumn("customer_zip_code_prefix",lpad(col("customer_zip_code_prefix"), 5,"0"))

df.select("customer_zip_code_prefix").show(10)

# to verify zipcode 
df.select("customer_zip_code_prefix",length("customer_zip_code_prefix").alias("zip_length")).show(20,truncate=False)

df.select([col(c).isNull().cast("int").alias(c) for c in df.columns]).show()


#add the data in hdfs
output_path = "hdfs://localhost:9000/ecommerce/processed/customers"
df.write\
  .mode("overwrite")\
  .parquet(output_path)

input("last press enter to close")