# Databricks notebook source
# One new daily file: 200 new claims, 50 corrections and 10 bad rows (synthetic)
# MAGIC %run ./_common

# COMMAND ----------

import csv, os, random
from datetime import datetime

stamp = datetime.now().strftime("%Y%m%d%H%M%S")
cols = ["claim_id", "provider_id", "member_id", "service_code", "service_date",
        "units", "billed_amount", "paid_amount"]

old = [r.asDict() for r in spark.table(t("silver", "claims")).select(*cols).orderBy(F.rand()).limit(50).collect()]
for r in old:
    r["paid_amount"] = round(float(r["paid_amount"]) * 0.9, 2)  # payment adjustment

new = [{"claim_id": f"N{stamp}{i:03d}", "provider_id": f"P{random.randint(1, 60):03d}",
        "member_id": f"M{random.randint(1, 4000):05d}", "service_code": "SVC001",
        "service_date": "2026-12-15", "units": 1, "billed_amount": 130.0, "paid_amount": 100.0}
       for i in range(210)]
for r in new[:10]:
    r["units"] = -1  # should be rejected

os.makedirs(f"{RAW_PATH}/incremental", exist_ok=True)
with open(f"{RAW_PATH}/incremental/claims_{stamp}.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=cols)
    w.writeheader()
    w.writerows(old + new)
