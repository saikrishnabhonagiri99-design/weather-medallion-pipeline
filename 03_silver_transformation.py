# Databricks notebook source
from pyspark.sql import functions as F

df_bronze = spark.table("weather_db.weather_bronze")

df_silver = df_bronze \
.withColumn("event_timestamp", F.to_timestamp("timestamp")) \
.withColumn("weather_date", F.to_date("event_timestamp")) \
.filter(F.col("temperature_c").isNotNull()) \
.dropDuplicates(["city", "event_timestamp"]) \
.select("city", "weather_date", "event_timestamp", "temperature_c", "humidity_pct", "wind_speed_kmh")

display(df_silver.limit(10))

# COMMAND ----------

df_silver.write.format("delta").mode("overwrite").saveAsTable("weather_db.weather_silver")
print("Silver table row count:", spark.table("weather_db.weather_silver").count())

# COMMAND ----------

