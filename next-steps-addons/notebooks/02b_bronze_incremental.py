# Databricks notebook source
# Auto Loader picks up only files it has not processed before
# MAGIC %run ./_common

# COMMAND ----------

schema = ("claim_id string, provider_id string, member_id string, service_code string, "
          "service_date string, units string, billed_amount string, paid_amount string")

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .schema(schema)
    .load(f"{RAW_PATH}/incremental/")
    .withColumn("_source_file", F.col("_metadata.file_name"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", f"/Volumes/{CATALOG}/landing/raw/_checkpoints/claims")
    .trigger(availableNow=True)
    .toTable(t("bronze", "claims"))
    .awaitTermination())
