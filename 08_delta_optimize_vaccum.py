# Databricks notebook source
display(spark.sql("OPTIMIZE weather_db.weather_silver ZORDER BY (city, weather_date)"))

# COMMAND ----------

spark.sql("VACUUM weather_db.weather_silver RETAIN 168 HOURS")
display(spark.sql("DESCRIBE DETAIL weather_db.weather_silver"))

# COMMAND ----------

