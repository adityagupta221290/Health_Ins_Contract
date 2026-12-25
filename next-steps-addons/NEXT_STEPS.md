# Next steps
Copy these folders into your repo (.github is hidden on some computers).

## 1. Incremental load
1. Run the original 00 to 04 once (the initial full load).
2. Run `01b_generate_increment`, then `02b_bronze_incremental`, `03b_silver_incremental`, `04_gold`.
3. Check: `DESCRIBE HISTORY provider_cost.silver.claims;` and open the MERGE row's operationMetrics.
   Expect about 200 inserts and 50 updates on a daily file. The first run also re-merges the initial rows.
4. Run 02b and 03b again without a new file: no new rows should be processed.
5. In the job, point the bronze and silver tasks at 02b and 03b.

Do not rerun 02 or 03 afterwards: they overwrite the tables and drop the increments.
To start over, rerun 01 to 04, delete `landing/raw/incremental` and `landing/raw/_checkpoints`, and drop `audit.watermarks`.
Gold is still rebuilt in full, which is fine at this size.

## 2. Column masking
Run `sql/column_mask.sql` while you are not in `phi_readers` and note the MASKED result.
Then add yourself to the group and query again. Stay in it when the pipeline runs, so MERGE works with real values.
Bronze still holds unmasked member_id, so keep access to it restricted.

## 3. CI bundle validation
1. In GitHub: Settings > Secrets and variables > Actions. Add `DATABRICKS_HOST` (workspace URL) and `DATABRICKS_TOKEN`.
2. Push to a branch and open a pull request. The Actions tab should show `validate`.
3. Break the indentation in `resources/job.yml`, push, watch it fail, then fix it.
