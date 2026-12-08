from pyspark.sql import SparkSession

spark = SparkSession.builder\
                            .appName("0list-Ecommerce-ETL")\
                            .master("local[*]")\
                            .getOrCreate()

print("Spark Session Created Successfully!")
print("spark Version:",spark.version)
