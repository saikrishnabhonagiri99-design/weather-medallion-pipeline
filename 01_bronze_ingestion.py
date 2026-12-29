# Databricks notebook source
import requests
from pyspark.sql import functions as F

# COMMAND ----------

url = "https://api." + "open-meteo.com" + "/v1/forecast"

# COMMAND ----------

params = {
"latitude": 17.3850,
"longitude": 78.4867,
"hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
"timezone": "Asia/Kolkata"
}

# COMMAND ----------

raw_data = requests.get(url, params=params).json()
hourly = raw_data["hourly"]

# COMMAND ----------

rows = list(zip(
hourly["time"],
hourly["temperature_2m"],
hourly["relative_humidity_2m"],
hourly["wind_speed_10m"]
))



# COMMAND ----------

columns = ["timestamp", "temperature_c", "humidity_pct", "wind_speed_kmh"]
df_bronze = spark.createDataFrame(rows, columns) \
.withColumn("city", F.lit("Hyderabad")) \
.withColumn("ingested_at", F.current_timestamp())

# COMMAND ----------

display(df_bronze.limit(10))

# COMMAND ----------

