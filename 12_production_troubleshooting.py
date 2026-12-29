# Databricks notebook source
from pyspark.sql import functions as F

df_silver = spark.table("weather_db.weather_silver")

# 1. Fix Data Skew using Salting (0 to 4 random salt keys)
df_salted = df_silver.withColumn("salt_key", (F.rand() * 5).cast("int"))
display(df_salted.groupBy("city", "salt_key").count().limit(10))

# 2. Handle Schema Evolution safely without breaking pipeline
df_new_col = df_silver.limit(5).withColumn("uv_index", F.lit(6.5))
df_new_col.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("weather_db.weather_silver")
print("Schema evolution (mergeSchema) succeeded!")

# COMMAND ----------

