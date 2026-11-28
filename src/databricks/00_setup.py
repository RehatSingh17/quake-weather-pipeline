# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC Creates the schema and the Unity Catalog **Volume** that acts as the landing zone.
# MAGIC Safe to re-run.

# COMMAND ----------

CATALOG = "workspace"          # Databricks Free Edition default catalog
SCHEMA  = "quake_weather"
VOLUME  = "landing"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
for sub in ("usgs", "weather"):
    dbutils.fs.mkdirs(f"{LANDING}/{sub}")

print("Landing zone ready:", LANDING)
display(dbutils.fs.ls(LANDING))
