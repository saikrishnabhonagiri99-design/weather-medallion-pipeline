# Databricks notebook source
from pyspark.sql import functions as F

df_silver = spark.table("weather_db.weather_silver")

city_meta = [
("Hyderabad", "Telangana", "South"),
("Bengaluru", "Karnataka", "South"),
("Mumbai", "Maharashtra", "West"),
("Delhi", "Delhi", "North"),
("Chennai", "Tamil Nadu", "South")
]
df_city_dim = spark.createDataFrame(city_meta, ["city", "state", "region"])

# Broadcast Join avoids expensive shuffle
df_enriched = df_silver.join(F.broadcast(df_city_dim), on="city", how="left")
display(df_enriched.limit(10))

# COMMAND ----------

df_enriched.explain("formatted")

# COMMAND ----------

df_enriched.write.format("delta") \
.mode("overwrite") \
.partitionBy("region") \
.saveAsTable("weather_db.weather_silver_partitioned")

print("Partitioned table saved! Total rows:", spark.table("weather_db.weather_silver_partitioned").count())

# COMMAND ----------

