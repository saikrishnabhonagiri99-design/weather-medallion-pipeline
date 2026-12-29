# Databricks notebook source
spark.sql("""
COMMENT ON TABLE workspace.weather_db.weather_gold_daily IS 
'Gold layer daily weather KPIs and 3-day moving averages across Indian metro cities'
""")

spark.sql("""
ALTER TABLE workspace.weather_db.weather_gold_daily 
ALTER COLUMN weather_alert COMMENT 'Alert category: Heat Alert, High Wind, or Normal'
""")

display(spark.sql("DESCRIBE TABLE EXTENDED workspace.weather_db.weather_gold_daily"))

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW workspace.weather_db.vw_weather_analyst AS
SELECT city, weather_date, avg_temp_c, moving_avg_3d_temp, weather_alert
FROM workspace.weather_db.weather_gold_daily
""")

display(spark.sql("SHOW GRANTS ON VIEW workspace.weather_db.vw_weather_analyst"))

# COMMAND ----------

