# Databricks notebook source
# Creates SYNTHETIC CSV files with deliberate dirty data. No real patient or provider data.
# MAGIC %run ./_common

# COMMAND ----------

import csv, random
from datetime import date, timedelta
random.seed(42)

def write(name, header, rows):
    with open(f"{RAW_PATH}/{name}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

def rand_date(a, b):
    return a + timedelta(days=random.randint(0, (b - a).days))

services = [("SVC001", "Office visit", "Primary care", 90), ("SVC002", "Specialist consult", "Specialist", 180),
            ("SVC003", "Blood panel", "Lab", 40), ("SVC004", "X-ray", "Imaging", 75),
            ("SVC005", "MRI scan", "Imaging", 650), ("SVC006", "Physical therapy", "Rehab", 110),
            ("SVC007", "ER visit", "Emergency", 900), ("SVC008", "Day surgery", "Surgery", 2400)]
regions = ["Northeast", "South", "Midwest", "West"]
specialties = ["General", "Cardiology", "Orthopedics", "Radiology"]

providers = [[f"P{i:03d}", f"Provider {i:03d}", random.choice(regions), random.choice(specialties)]
             for i in range(1, 61)]

contracts, rates = [], []
for p in providers:
    provider_factor = random.uniform(0.85, 1.25)
    for year, uplift in [(2025, 1.0), (2026, 1.04)]:
        cid = f"C{p[0][1:]}-{year}"
        contracts.append([cid, p[0], random.choice(["Fee for service", "Value based"]),
                          f"{year}-01-01", f"{year}-12-31"])
        for code, _, _, base in services:
            rates.append([cid, code, round(base * provider_factor * uplift, 2)])
rate_lookup = {(r[0], r[1]): r[2] for r in rates}

claims = []
for i in range(1, 20001):
    p = random.choice(providers)[0]
    code = random.choices([s[0] for s in services], weights=[30, 15, 20, 12, 6, 10, 5, 2])[0]
    d = rand_date(date(2025, 1, 1), date(2026, 11, 30))
    units = random.randint(1, 3)
    expected = units * rate_lookup[(f"C{p[1:]}-{d.year}", code)]
    paid = expected * (random.uniform(1.08, 1.35) if random.random() < 0.08 else 1.0)  # overpayments
    claims.append([f"CLM{i:06d}", p, f"M{random.randint(1, 4000):05d}", code, d.isoformat(),
                   units, round(expected * 1.3, 2), round(paid, 2)])

# Inject dirty data
for r in random.sample(claims, 1500):
    issue = random.choice(["null_provider", "bad_date", "other_format", "neg_units", "null_paid", "orphan", "spaces"])
    if issue == "null_provider": r[1] = ""
    elif issue == "bad_date": r[4] = random.choice(["2025-13-45", "N/A", "31/02/2025", ""])
    elif issue == "other_format": r[4] = date.fromisoformat(r[4]).strftime("%d/%m/%Y")  # valid, must be parsed
    elif issue == "neg_units": r[5] = -1
    elif issue == "null_paid": r[7] = ""
    elif issue == "orphan": r[1] = "P999"
    elif issue == "spaces": r[3] = f"  {r[3].lower()} "
claims += [list(r) for r in random.sample(claims, 600)]  # exact duplicates
random.shuffle(claims)

for p in random.sample(providers, 10):
    p[2] = f" {p[2].upper()} "  # messy region text
providers += [list(p) for p in providers[:3]]

write("providers", ["provider_id", "provider_name", "region", "specialty"], providers)
write("services", ["service_code", "service_name", "category"], [s[:3] for s in services])
write("contracts", ["contract_id", "provider_id", "contract_type", "start_date", "end_date"], contracts)
write("rates", ["contract_id", "service_code", "contracted_rate"], rates)
write("claims", ["claim_id", "provider_id", "member_id", "service_code", "service_date",
                 "units", "billed_amount", "paid_amount"], claims)
