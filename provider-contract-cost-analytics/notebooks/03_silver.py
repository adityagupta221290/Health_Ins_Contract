# Databricks notebook source
# Silver: standardise, type, dedupe, validate. Bad rows are quarantined, not silently dropped.
# MAGIC %run ./_common

# COMMAND ----------

def bronze(name):
    return spark.table(t("bronze", name)).drop("_source_file", "_ingested_at")

providers = (bronze("providers")
    .withColumn("region", F.initcap(F.trim("region")))
    .dropDuplicates(["provider_id"]))
services = bronze("services").dropDuplicates(["service_code"])
contracts = (bronze("contracts")
    .withColumn("start_date", F.expr("cast(try_to_timestamp(start_date, 'yyyy-MM-dd') as date)"))
    .withColumn("end_date", F.expr("cast(try_to_timestamp(end_date, 'yyyy-MM-dd') as date)"))
    .dropDuplicates(["contract_id"]))
rates = (bronze("rates")
    .withColumn("contracted_rate", F.expr("try_cast(contracted_rate as decimal(12,2))"))
    .dropDuplicates(["contract_id", "service_code"]))
for name, df in [("providers", providers), ("services", services), ("contracts", contracts), ("rates", rates)]:
    save(df, "silver", name)

# COMMAND ----------

raw = bronze("claims")
raw_count = raw.count()
deduped = raw.dropDuplicates()
dup_count = raw_count - deduped.count()

typed = (deduped
    .withColumn("service_code", F.upper(F.trim("service_code")))
    .withColumn("service_date", F.expr(
        "cast(coalesce(try_to_timestamp(service_date, 'yyyy-MM-dd'), "
        "try_to_timestamp(service_date, 'dd/MM/yyyy')) as date)"))
    .withColumn("units", F.expr("try_cast(units as int)"))
    .withColumn("billed_amount", F.expr("try_cast(billed_amount as decimal(12,2))"))
    .withColumn("paid_amount", F.expr("try_cast(paid_amount as decimal(12,2))")))

known = providers.select("provider_id", F.lit(True).alias("_known"))
checked = (typed.join(known, "provider_id", "left")
    .withColumn("reject_reason",
        F.when(F.col("provider_id").isNull(), "null_provider")
         .when(F.col("_known").isNull(), "unknown_provider")
         .when(F.col("service_date").isNull(), "bad_date")
         .when(F.col("units").isNull() | (F.col("units") <= 0), "bad_units")
         .when(F.col("paid_amount").isNull(), "null_paid"))
    .drop("_known"))

save(checked.filter("reject_reason is null").drop("reject_reason"), "silver", "claims")
save(checked.filter("reject_reason is not null"), "silver", "claims_rejected")

# COMMAND ----------

clean = spark.table(t("silver", "claims"))
rejected = spark.table(t("silver", "claims_rejected"))
n_clean, n_rej = clean.count(), rejected.count()

log_check("silver", "claims", "duplicate_rows_removed", dup_count, raw_count)
for r in rejected.groupBy("reject_reason").count().collect():
    log_check("silver", "claims", f"rejected_{r['reject_reason']}", r["count"], raw_count)
log_check("silver", "claims", "claim_id_unique",
          n_clean - clean.select("claim_id").distinct().count(), n_clean, "CRITICAL")
log_check("silver", "claims", "row_reconciliation",
          abs(raw_count - dup_count - n_clean - n_rej), raw_count, "CRITICAL")
log_check("silver", "claims", "reject_rate_under_10pct",
          n_rej if n_rej > 0.10 * raw_count else 0, raw_count, "CRITICAL")
