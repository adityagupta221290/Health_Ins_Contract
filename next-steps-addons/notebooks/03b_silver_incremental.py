# Databricks notebook source
# Process only new Bronze rows and MERGE them into Silver on claim_id
# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql.window import Window

wm = t("audit", "watermarks")
spark.sql(f"CREATE TABLE IF NOT EXISTS {wm} (table_name string, last_ts timestamp)")
last = spark.table(wm).filter("table_name = 'claims'").agg(F.max("last_ts")).first()[0]

new = spark.table(t("bronze", "claims"))
if last:
    new = new.filter(F.col("_ingested_at") > F.lit(last))
high = new.agg(F.max("_ingested_at")).first()[0]
if high is None:
    dbutils.notebook.exit("No new rows")
new = new.filter(F.col("_ingested_at") <= F.lit(high))

# COMMAND ----------

typed = (new
    .withColumn("service_code", F.upper(F.trim("service_code")))
    .withColumn("service_date", F.expr(
        "cast(coalesce(try_to_timestamp(service_date, 'yyyy-MM-dd'), "
        "try_to_timestamp(service_date, 'dd/MM/yyyy')) as date)"))
    .withColumn("units", F.expr("try_cast(units as int)"))
    .withColumn("billed_amount", F.expr("try_cast(billed_amount as decimal(12,2))"))
    .withColumn("paid_amount", F.expr("try_cast(paid_amount as decimal(12,2))")))

known = spark.table(t("silver", "providers")).select("provider_id", F.lit(True).alias("_known"))
checked = (typed.join(known, "provider_id", "left")
    .withColumn("reject_reason",
        F.when(F.col("provider_id").isNull(), "null_provider")
         .when(F.col("_known").isNull(), "unknown_provider")
         .when(F.col("service_date").isNull(), "bad_date")
         .when(F.col("units").isNull() | (F.col("units") <= 0), "bad_units")
         .when(F.col("paid_amount").isNull(), "null_paid"))
    .drop("_known"))

# Keep one row per claim: the latest arrival
latest = Window.partitionBy("claim_id").orderBy(F.col("_ingested_at").desc())

def one_per_claim(df):
    return (df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1")
              .drop("_rn", "_source_file", "_ingested_at"))

good = one_per_claim(checked.filter("reject_reason is null")).drop("reject_reason")
bad = one_per_claim(checked.filter("reject_reason is not null"))

# COMMAND ----------

def merge(df, table):
    df.createOrReplaceTempView("updates")
    spark.sql(f"""
        MERGE INTO {t('silver', table)} AS tgt
        USING updates AS src ON tgt.claim_id = src.claim_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

merge(good, "claims")
merge(bad, "claims_rejected")
# A claim that is now valid leaves quarantine
good.select("claim_id").createOrReplaceTempView("fixed")
spark.sql(f"DELETE FROM {t('silver', 'claims_rejected')} WHERE claim_id IN (SELECT claim_id FROM fixed)")

clean = spark.table(t("silver", "claims"))
total = clean.count()
log_check("silver", "claims", "claim_id_unique",
          total - clean.select("claim_id").distinct().count(), total, "CRITICAL")

# Move the watermark only after everything above succeeded
spark.createDataFrame([("claims", high)], "table_name string, last_ts timestamp") \
     .write.mode("append").saveAsTable(wm)
