# Databricks notebook source
from pyspark.sql import functions as F

incoming_batch = [
("Hyderabad", "2026-12-30 10:00:00", 28.5, 55, 10.2),
("Mumbai", "2026-12-30 10:00:00", 31.0, 72, 14.5),
("Delhi", "2026-12-30 10:00:00", 19.2, 60, 8.0),
("UnknownCity", "2026-12-30 10:00:00", 145.0, 50, 5.0),
("Chennai", "2026-12-30 10:00:00", 29.0, -15, 12.0),
(None, "2026-12-30 10:00:00", 24.0, 65, 7.0)
]
df_raw_batch = spark.createDataFrame(incoming_batch, ["city", "timestamp", "temperature_c", "humidity_pct", "wind_speed_kmh"])

valid_condition = (
F.col("city").isNotNull() &
F.col("temperature_c").between(-50, 60) &
F.col("humidity_pct").between(0, 100)
)
df_valid = df_raw_batch.filter(valid_condition)
df_quarantine = df_raw_batch.filter(~valid_condition) \
.withColumn("quarantine_reason", F.lit("Failed DQ check: null city or out-of-range metric")) \
.withColumn("quarantined_at", F.current_timestamp())

print(f"Valid rows: {df_valid.count()} | Quarantined rows: {df_quarantine.count()}")
display(df_quarantine)

# COMMAND ----------

df_quarantine.write.format("delta").mode("overwrite").saveAsTable("weather_db.weather_quarantine")
print("Quarantine table saved successfully!")

# COMMAND ----------

