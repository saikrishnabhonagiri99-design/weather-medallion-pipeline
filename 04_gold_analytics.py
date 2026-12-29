# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_silver = spark.table("weather_db.weather_silver")

df_daily = df_silver.groupBy("city", "weather_date").agg(
F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
F.max("temperature_c").alias("max_temp_c"),
F.min("temperature_c").alias("min_temp_c"),
F.round(F.avg("humidity_pct"), 1).alias("avg_humidity_pct"),
F.max("wind_speed_kmh").alias("max_wind_kmh")
)

display(df_daily.orderBy("city", "weather_date").limit(10))

# COMMAND ----------

window_spec = Window.partitionBy("city").orderBy("weather_date").rowsBetween(-2, 0)

df_gold = df_daily \
.withColumn("moving_avg_3d_temp", F.round(F.avg("avg_temp_c").over(window_spec), 2)) \
.withColumn("temp_rank_in_city", F.dense_rank().over(Window.partitionBy("city").orderBy(F.desc("max_temp_c")))) \
.withColumn("weather_alert",
F.when(F.col("max_temp_c") >= 35.0, "Heat Alert")
.when(F.col("max_wind_kmh") >= 25.0, "High Wind")
.otherwise("Normal")
)

display(df_gold.orderBy("city", "weather_date").limit(15))

# COMMAND ----------

df_gold.write.format("delta").mode("overwrite").saveAsTable("weather_db.weather_gold_daily")
print("Gold table row count:", spark.table("weather_db.weather_gold_daily").count())

# COMMAND ----------

