# Databricks notebook source
from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/weather_db/raw_landing"
checkpoint_path = "/Volumes/workspace/weather_db/raw_landing/_checkpoints/weather_autoloader"

df_stream = (
spark.readStream
.format("cloudFiles")
.option("cloudFiles.format", "json")
.option("cloudFiles.schemaLocation", checkpoint_path)
.load(raw_path)
.withColumn("source_file", F.col("_metadata.file_path"))
.withColumn("loaded_at", F.current_timestamp())
)

query = (
df_stream.writeStream
.format("delta")
.option("checkpointLocation", checkpoint_path)
.trigger(availableNow=True)
.toTable("weather_db.weather_bronze_stream")
)
query.awaitTermination()
print("Auto Loader ingestion complete! Row count:", spark.table("weather_db.weather_bronze_stream").count())

# COMMAND ----------

display(spark.table("weather_db.weather_bronze_stream"))

# COMMAND ----------

