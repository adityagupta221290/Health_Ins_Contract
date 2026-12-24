# Databricks notebook source
# Bronze: raw data as received (all strings) plus load metadata
# MAGIC %run ./_common

# COMMAND ----------

for name in ["providers", "services", "contracts", "rates", "claims"]:
    df = (spark.read.option("header", True).csv(f"{RAW_PATH}/{name}.csv")
          .withColumn("_source_file", F.lit(f"{name}.csv"))
          .withColumn("_ingested_at", F.current_timestamp()))
    save(df, "bronze", name)
    n = spark.table(t("bronze", name)).count()
    log_check("bronze", name, "table_not_empty", 0 if n else 1, n, "CRITICAL")
