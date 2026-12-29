# Databricks notebook source
spark.sql("CREATE VOLUME IF NOT EXISTS weather_db.raw_landing")
print("Landing Volume created successfully!")

# COMMAND ----------

import requests, json
from datetime import datetime

cities = {"Hyderabad": (17.3850, 78.4867), "Bengaluru": (12.9716, 77.5946)}
url = "https://api." + "open-meteo.com" + "/v1/forecast"
run_date = datetime.now().strftime("%Y%m%d_%H%M")

for city, (lat, lon) in cities.items():
    raw = requests.get(url, params={"latitude": lat, "longitude": lon, "hourly": "temperature_2m"}).json()
    file_path = f"/Volumes/workspace/weather_db/raw_landing/{city.lower()}_{run_date}.json"
    with open(file_path, "w") as f:
        json.dump(raw, f)
    print("Saved raw JSON:", file_path)

# COMMAND ----------


display(dbutils.fs.ls("/Volumes/workspace/weather_db/raw_landing"))

# COMMAND ----------

