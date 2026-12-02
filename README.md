# SalesFlow

Incremental **ETL pipeline** in Python that loads sales data into a **Kimball star schema**, with **watermark-based CDC**, an **SCD Type 2** customer dimension, idempotent loads and a persisted data-quality reject log.

```
CSV / REST API ──extract──▶ transform ──▶ load ──▶ star schema
                            (clean, cast,    │      dim_customer (SCD2)   fact_sales
                             dedupe,         │      dim_product           dim_date
                             validate)       └─▶ etl_watermark (CDC)  etl_rejects (DQ)
```

## Design

| Concern | Approach |
|---|---|
| **Incremental loads (CDC)** | A watermark (`max(updated_at)`) is stored per pipeline; the next run only processes rows newer than it. The watermark advances in the same transaction as the load, so a failed run is retried safely. |
| **SCD Type 2** | `dim_customer` keeps history (`effective_from`, `effective_to`, `is_current`). A change in name or region closes the old row and opens a new one. Facts point at the version that was current when the sale was loaded. |
| **Idempotency** | Facts are keyed by `sale_id` and upserted, so reruns and `--full-refresh` never duplicate rows. |
| **Data quality** | Invalid rows (missing keys, bad dates, non-positive or fractional quantity, negative price) are rejected **with a reason** into `etl_rejects` instead of being dropped silently. Duplicates keep the most recently updated version. |
| **Transactions** | Each batch loads in one transaction. |

## Run

```bash
pip install -r requirements.txt
python -m salesflow.pipeline --csv data/sales_sample.csv          # first run: loads everything
python -m salesflow.pipeline --csv data/sales_sample.csv          # second run: 0 incremental rows
python -m salesflow.pipeline --csv data/sales_sample.csv --full-refresh
python -m salesflow.pipeline --api https://example.com/sales.json # JSON array source
```

Sample output on `data/sales_sample.csv` (15 source rows incl. duplicates and deliberately bad data):

```json
{ "facts_loaded": 10, "customer_versions": 5, "rejected": 4, "source_rows": 15, "incremental_rows": 15 }
```

Example reports are in [`sql/analytics.sql`](sql/analytics.sql) (revenue by month/region, top products, SCD2 history, reject reasons). The result tables are plain SQL, so they can feed Power BI or any BI tool.

## Tests

```bash
python -m pytest -q      # 26 tests: transform rules, CDC, idempotency, SCD2 history, rejects, end-to-end
```

## Known limits

- Target is **SQLite** via SQLAlchemy so it runs anywhere. The schema uses portable types, but the `INSERT ... ON CONFLICT` and `INSERT OR IGNORE` upserts are SQLite syntax and would need a dialect change (for example `MERGE` on SQL Server).
- The sample data is synthetic. The `--api` mode is implemented but has no automated test against a live endpoint.
- Rows are loaded one at a time inside the transaction. That is fine for the sample size; a production load would use bulk operations.
- No orchestrator (Airflow etc.) yet. Scheduling is left to cron/Task Scheduler.
