# Provider Contract Cost Analytics

A small lakehouse project on **synthetic data**: are providers being paid in line with their contracted rates, and where is cost concentrated?

```
CSV (Volume) -> Bronze (raw) -> Silver (clean, dedupe, quarantine) -> Gold (star schema) -> Power BI / AI/BI
                      \____________ data-quality results: audit.dq_results ____________/
```

## Data model
| Gold table | Grain |
|---|---|
| fact_cost_monthly | month, provider, service, contract |
| dim_provider | provider |
| dim_service | service code |
| cost_by_provider / region / service | summaries |

## Step by step (about 2 to 3 evenings)

### 1. Set up
1. Sign up for Databricks Free Edition (it is serverless only, for non-commercial use).
2. Create an empty GitHub repo. Upload the contents of this folder to it.
3. In Databricks: **Workspace > Create > Git folder**, paste the repo URL. Link your GitHub account under **Settings > Linked accounts**.

### 2. Run the pipeline
Run these in order from `notebooks/`, attached to serverless:
`00_setup` → `01_generate_data` → `02_bronze` → `03_silver` → `04_gold`

If `CREATE CATALOG` is refused, set `CATALOG = "workspace"` in `_common.py`, remove the CREATE CATALOG line, and replace `provider_cost` in the SQL files.

### 3. Check your results
```sql
SELECT * FROM provider_cost.audit.dq_results ORDER BY run_ts DESC;
SELECT reject_reason, COUNT(*) FROM provider_cost.silver.claims_rejected GROUP BY 1;
SELECT * FROM provider_cost.gold.cost_by_region;
```
WARN checks are expected to FAIL (the dirty data is deliberate). CRITICAL checks must PASS.
Exercise: break something (e.g. remove `dropDuplicates()` in Silver) and watch the job stop.

### 4. Unity Catalog
Create a group `report_readers`, then run `sql/grants.sql` in the SQL editor. Readers can query Gold only.

### 5. Schedule the job
**Jobs & Pipelines > Create job**. Add three notebook tasks, `02_bronze` → `03_silver` → `04_gold`, each depending on the previous one. Add job parameter `run_id` = `{{job.run_id}}`. Add a daily schedule and a failure email. Press **Run now**, then screenshot the green run into `images/`. (`resources/job.yml` is the same job as code.)

### 6. Power BI
1. In Databricks, open **SQL Warehouses > your warehouse > Connection details**. Copy the server hostname and HTTP path.
2. Create a personal access token under **Settings > Developer**. Never commit it.
3. Power BI Desktop: **Get data > Azure Databricks** (works for Free Edition too). Choose **Import** and load `fact_cost_monthly`, `dim_provider`, `dim_service`.
4. Add the table and measures from `powerbi/measures.dax` (one at a time). Mark `Date` as a date table.
5. Relationships (one-to-many, single direction): `Date[Date]` → `fact[month]`, `dim_provider` → `fact`, `dim_service` → `fact`.
6. Build three pages:

| Page | Visuals |
|---|---|
| Executive summary | Cards: Total Paid, Expected, Variance %, Claims. Line: paid vs expected by month. Bar: paid by region. Slicers: year, region |
| Provider variance | Table of providers with conditional formatting on Variance %. Scatter: claims vs cost per claim. Drill-through to provider |
| Service utilisation | Bar: paid by category. Matrix: service by region. Paid YoY % (compare like months: 2026 ends in November) |

7. **File > Save as > Power BI project (.pbip)** into `powerbi/`, so Git can track it as text. Commit from your computer. Export screenshots or a PDF into `images/`.

No Windows PC? Build the same pages as a Databricks AI/BI dashboard using `sql/dashboard_queries.sql`, then export it (`.lvdash.json`) into the repo.

### 7. Publish
Commit and push from the Git folder. Add your screenshots to this README and link the repo from your portfolio.

## Design decisions
- Bronze keeps everything as text so nothing is lost on load.
- Bad rows are quarantined with a reason, and row counts reconcile.
- Gold is overwritten on each run, so reruns do not double count.
- Readers get Gold only, following least privilege.

## Limitations
Synthetic data, full reload (no incremental MERGE), one rate per contract and service, no real PHI or HIPAA controls.
Next steps: incremental load with MERGE, column masking, CI with bundle validation.
