# Databricks notebook source
# Shared config and data-quality helpers. Loaded by other notebooks with %run ./_common
from datetime import datetime, timezone
from pyspark.sql import functions as F

CATALOG = "provider_cost"
RAW_PATH = f"/Volumes/{CATALOG}/landing/raw"

dbutils.widgets.text("run_id", "manual")
RUN_ID = dbutils.widgets.get("run_id")

def t(schema, table):
    return f"{CATALOG}.{schema}.{table}"

def save(df, schema, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t(schema, table))

def log_check(layer, table, check, failed, total, severity="WARN"):
    """Append one result to audit.dq_results. A failed CRITICAL check stops the job."""
    status = "PASS" if failed == 0 else "FAIL"
    row = [(RUN_ID, datetime.now(timezone.utc), layer, table, check,
            int(failed), int(total), severity, status)]
    schema = ("run_id string, run_ts timestamp, layer string, table_name string, check_name string, "
              "failed_rows long, total_rows long, severity string, status string")
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(t("audit", "dq_results"))
    if status == "FAIL" and severity == "CRITICAL":
        raise ValueError(f"DQ failed: {layer}.{table} - {check} ({failed} rows)")
