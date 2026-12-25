# Databricks notebook source
# MAGIC %run ./_common

# COMMAND ----------

s = lambda n: spark.table(t("silver", n))

priced = (s("claims").alias("c")
    .join(s("contracts").alias("k"),
          (F.col("c.provider_id") == F.col("k.provider_id")) &
          F.col("c.service_date").between(F.col("k.start_date"), F.col("k.end_date")), "left")
    .join(s("rates").alias("r"),
          (F.col("k.contract_id") == F.col("r.contract_id")) &
          (F.col("c.service_code") == F.col("r.service_code")), "left")
    .select("c.*", "k.contract_id",
            (F.col("c.units") * F.col("r.contracted_rate")).alias("expected_amount")))

n_claims, n_priced = s("claims").count(), priced.count()
log_check("gold", "fact_cost_monthly", "no_join_fanout", abs(n_priced - n_claims), n_claims, "CRITICAL")
log_check("gold", "fact_cost_monthly", "claims_without_rate",
          priced.filter("expected_amount is null").count(), n_priced)

fact = (priced.groupBy(F.trunc("service_date", "month").alias("month"),
                       "provider_id", "service_code", "contract_id")
    .agg(F.count("*").alias("claim_count"), F.sum("units").alias("units"),
         F.sum("billed_amount").alias("billed_amount"), F.sum("paid_amount").alias("paid_amount"),
         F.sum("expected_amount").alias("expected_amount"),
         F.sum(F.when(F.col("paid_amount") > F.col("expected_amount") + 0.01, 1).otherwise(0))
          .alias("overpaid_claims"))
    .withColumn("variance_amount", F.col("paid_amount") - F.col("expected_amount")))

save(fact, "gold", "fact_cost_monthly")
save(s("providers"), "gold", "dim_provider")
save(s("services"), "gold", "dim_service")

g = spark.table(t("gold", "fact_cost_monthly"))
full = g.join(s("providers"), "provider_id").join(s("services"), "service_code")
for table, keys in [("cost_by_provider", ["provider_id", "provider_name", "region"]),
                    ("cost_by_region", ["region"]),
                    ("cost_by_service", ["service_code", "service_name", "category"])]:
    save(full.groupBy(*keys).agg(
            F.sum("claim_count").alias("claim_count"), F.sum("paid_amount").alias("paid_amount"),
            F.sum("expected_amount").alias("expected_amount"),
            F.sum("variance_amount").alias("variance_amount")), "gold", table)

silver_paid = s("claims").agg(F.sum("paid_amount")).first()[0]
gold_paid = g.agg(F.sum("paid_amount")).first()[0]
log_check("gold", "fact_cost_monthly", "paid_amount_reconciles",
          0 if silver_paid == gold_paid else 1, 1, "CRITICAL")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM provider_cost.audit.dq_results ORDER BY run_ts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT reject_reason, COUNT(*) FROM provider_cost.silver.claims_rejected GROUP BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM provider_cost.gold.cost_by_region;
