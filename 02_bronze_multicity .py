# Databricks notebook source
import requests
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# COMMAND ----------

cities = {
"Hyderabad": (17.3850, 78.4867),
"Bengaluru": (12.9716, 77.5946),
"Mumbai": (19.0760, 72.8777),
"Delhi": (28.7041, 77.1025),
"Chennai": (13.0827, 80.2707)
}

# COMMAND ----------

bronze_schema = StructType([
StructField("city", StringType(), True),
StructField("timestamp", StringType(), True),
StructField("temperature_c", DoubleType(), True),
StructField("humidity_pct", IntegerType(), True),
StructField("wind_speed_kmh", DoubleType(), True)
])

# COMMAND ----------

url = "https://api." + "open-meteo.com" + "/v1/forecast"

# COMMAND ----------

all_rows = []
for city_name, (lat, lon) in cities.items():
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
        "timezone": "Asia/Kolkata"
    }
    raw_data = requests.get(url, params=params).json()
    hourly = raw_data["hourly"]

    city_rows = list(zip(
        [city_name] * len(hourly["time"]),
        hourly["time"],
        [float(x) if x is not None else None for x in hourly["temperature_2m"]],
        [int(x) if x is not None else None for x in hourly["relative_humidity_2m"]],
        [float(x) if x is not None else None for x in hourly["wind_speed_10m"]]
    ))
    all_rows.extend(city_rows)

# COMMAND ----------


print(f"Total rows fetched across {len(cities)} cities:", len(all_rows))

# COMMAND ----------

df_bronze = spark.createDataFrame(all_rows, schema=bronze_schema) \
.withColumn("ingested_at", F.current_timestamp())

df_bronze.printSchema()
display(df_bronze.groupBy("city").count())

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS weather_db")
df_bronze.write.format("delta").mode("overwrite").saveAsTable("weather_db.weather_bronze")
print("Bronze Delta table saved successfully!")

# COMMAND ----------

