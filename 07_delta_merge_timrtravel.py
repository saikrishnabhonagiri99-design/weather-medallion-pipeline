# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql import functions as F

target_table = DeltaTable.forName(spark, "weather_db.weather_silver")

# Simulate 1 updated row + 1 brand-new city row
updates_data = [
("Hyderabad", "2026-12-29", "2026-12-29 01:00:00", 25.5, 65, 8.2),
("Pune", "2026-12-29", "2026-12-29 01:00:00", 22.0, 60, 6.5)
]
df_updates = spark.createDataFrame(updates_data, ["city", "weather_date", "event_timestamp", "temperature_c", "humidity_pct", "wind_speed_kmh"]) \
.withColumn("weather_date", F.to_date("weather_date")) \
.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))

target_table.alias("t").merge(
    df_updates.alias("s"),
"t.city = s.city AND t.event_timestamp = s.event_timestamp"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

print("MERGE completed! New row count:", spark.table("weather_db.weather_silver").count())

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY weather_db.weather_silver"))

# COMMAND ----------

