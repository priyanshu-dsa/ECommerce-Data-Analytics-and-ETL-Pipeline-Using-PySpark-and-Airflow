from spark_session import spark
from pyspark.sql.functions import *

input_path = "hdfs://localhost:9000/ecommerce/raw/olist_products_dataset.csv"

df = spark.read\
               .option("header",True)\
               .option("inferschema",True)\
               .csv(input_path)

df.printSchema()
df.show()
print(df.count())

#null verification

df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns ]).show()


# duplicate verification
print(df.select("product_id").distinct().count())

#Validate product measurements
print(df.filter( (col("product_weight_g") <= 0)| 
          (col("product_length_cm") <= 0)|
          (col("product_height_cm") <=0)|
          (col("product_width_cm") <=0)).count())

df.filter( (col("product_weight_g") <= 0)| 
          (col("product_length_cm") <= 0)|
          (col("product_height_cm") <=0)|
          (col("product_width_cm") <=0)).show()


#Check product category distribution
df.groupby("product_category_name").count().orderBy(col("count").desc()).show(20,truncate=False)


#Calculate average product measurements
df.select(
     avg(col("product_weight_g")).alias("avg_weight"),
      avg(col("product_length_cm")).alias("avg_length"),
       avg(col("product_width_cm")).alias("avg_width"),
        avg(col("product_height_cm")).alias("avg_height"),
).show()

#Calculate product volume
df=df.withColumn("product_volume",col("product_length_cm")*col("product_width_cm")*col("product_height_cm"))
#Calculate average volume by category

df.groupBy("product_category_name") \
    .agg(
        round(avg("product_volume"), 2).alias("avg_volume")
    ) \
    .orderBy(col("avg_volume").desc()) \
    .show(20, truncate=False)

print(df.count())
print(df.columns)

df.write.mode("overwrite").parquet("hdfs://localhost:9000/ecommerce/processed/products")
