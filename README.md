# Retail Data Engineering Pipeline

[![Python and PySpark CI](https://github.com/bharadwajchinthala/retail-snowflake-dbt-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/bharadwajchinthala/retail-snowflake-dbt-pipeline/actions/workflows/ci.yml)

**PySpark · Snowflake · dbt · Faker · pytest · GitHub Actions · Airflow DAG**

Built and benchmarked an end-to-end retail analytics batch pipeline, from synthetic orders to Snowflake models with data-quality checks. The project includes a dbt incremental sales model, SCD Type 2 customer history, CI tests, and a locally verified Airflow DAG.

## Architecture

![Retail data pipeline architecture](docs/architecture.svg)

## Measured results

**One-million-order run verified on December 2, 2026.**

| Metric | Verified outcome |
|---|---:|
| Synthetic retail orders processed | **1,000,000** |
| Customer profiles loaded | **5,000** |
| Total local pipeline runtime | **55.4 seconds** |
| PySpark CSV → Parquet stage | **8.1 seconds** |
| Snowflake stage + `COPY INTO` | **30.4 seconds** |
| dbt build | **14/14 operations passed** |
| dbt quality tests | **10/10 passed** |
| Python automated tests | **4/4 passed** |
| Completed orders in sales mart | **600,436** |
| Completed gross revenue (synthetic) | **$455,131,907.31** |

**Validation:** Snowflake contained 1,000,000 rows in both `RAW.SILVER_ORDERS` and `DBT_DEV.STG_ORDERS`. The benchmark command was:

```bash
python -m src.run_pipeline --count 1000000 --customer-version 2 --full-refresh
```

The 55.4-second measurement includes local execution and Snowflake authentication. It is a single measured synthetic workload, not a production SLA. The full-refresh benchmark rebuilt the incremental mart; incremental changed-sales correctness has been verified separately on BigQuery; no separate performance benchmark is claimed.

## Airflow orchestration — Verified local DAG run

A manual Airflow run on **December 2, 2026** completed successfully in **54.25 seconds**, with **5/5 green tasks** and **0 failures**:

`generate_data` → `unit_tests` → `spark_transform` → `snowflake_copy_into` → `dbt_build`.

This is a verified **local Airflow standalone execution**, not a production deployment. The DAG defaults to 1,000 synthetic orders, independently of the prior one-million-order CLI benchmark.

![Airflow DAG run showing five successful tasks](docs/airflow-dag-success.png)

## SCD Type 2 — Verified change history

A repeat batch changed the customer tier for 250 of 5,000 synthetic customer profiles, and the later locally executed Airflow DAG restored the initial customer tier. The dbt snapshot preserved **three versions** for customer `CUST000020`:

| Customer | Tier | Record state |
|---|---|---|
| `CUST000020` | `bronze` | Historical (initial profile) |
| `CUST000020` | `platinum` | Historical (changed profile) |
| `CUST000020` | `bronze` | Current; `DBT_VALID_TO` is NULL |

![Snowflake customer SCD Type 2 version history query results](docs/snowflake-scd2-history.png)

**Query used to verify the snapshot:**

```sql
SELECT CUSTOMER_ID, CUSTOMER_TIER, DBT_VALID_FROM, DBT_VALID_TO
FROM RETAIL_PORTFOLIO.DBT_SNAPSHOTS.CUSTOMER_HISTORY
WHERE CUSTOMER_ID = 'CUST000020'
ORDER BY DBT_VALID_FROM;
```


## Implementation

- **Generation and transformation:** Seeded Python/Faker order and customer data; PySpark validation, deduplication, gross amount calculation, Parquet output.
- **Bulk ingestion:** Snowflake internal stages, `PUT`, and `COPY INTO`, with row-count checks before swapping dedicated project tables.
- **Analytics:** dbt staging views, `daily_sales` incremental `MERGE` with 7-day lookback, customer SCD Type 2 snapshot, and 10 data tests.
- **Orchestration:** Verified five-stage CLI runner and an Apache Airflow DAG executed locally with **5/5 successful tasks** in **54.25 seconds** (manual trigger; December 2, 2026).
- **CI:** Python and PySpark unit tests run in GitHub Actions on push and pull requests. CI deliberately excludes the credentialed Snowflake run.

## Limitations

- Synthetic data, not a production workload.
- No source CDC or exactly-once ingestion.
- Airflow DAG demonstrated locally, not deployed.

## Run locally

Requires Python 3.11, Java 17, Snowflake access, and a compatible dbt-Snowflake profile.

```bash
git clone https://github.com/bharadwajchinthala/retail-snowflake-dbt-pipeline.git
cd retail-snowflake-dbt-pipeline
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Initialize the Snowflake database with [`sql/setup.sql`](sql/setup.sql), configure dbt profile `retail_analytics` with output schema `DBT_DEV`, and set up a **local ignored** `.env` following [`.env.example`](.env.example). Grant permission for dbt's `DBT_SNAPSHOTS` schema.

```bash
set -a
source .env
set +a

# Start with a small, safe dataset and full refresh
python -m src.run_pipeline --count 1000 --full-refresh

# After verification, reproduce the million-order batch
python -m src.run_pipeline --count 1000000 --full-refresh
```

To demonstrate SCD Type 2, run with `--customer-version 1`, then execute a later batch with `--customer-version 2`. A full refresh is necessary when rewriting historical orders across the same original dates.

**Project code:** [Python generator](src/generate_data.py) · [PySpark transformations](src/transform_orders.py) · [Snowflake bulk loader](src/load_bulk_snowflake.py) · [dbt incremental mart](dbt/models/marts/daily_sales.sql) · [SCD2 snapshot](dbt/snapshots/customer_history.sql) · [Airflow DAG](dags/retail_batch_pipeline.py) · [CI workflow](.github/workflows/ci.yml)


---

## Google Cloud extension — GCS + BigQuery + dbt

**Validated December 8, 2026.**

The original Snowflake retail pipeline was extended to Google Cloud while
preserving the Snowflake dbt target. The GCP path uses Google Cloud Storage
for source files, BigQuery for analytics storage and computation, and dbt
for staging models, incremental sales aggregation, and customer snapshots.

### GCP architecture

```text
Synthetic retail data
    |
Python / PySpark -> cleaned Parquet and customer CSV
    |
Google Cloud Storage (US-CENTRAL1)
    |
BigQuery retail_raw
    |-- silver_orders
    |-- customers
    |
dbt target: bigquery_dev
    |-- staging views
    |-- partitioned daily_sales incremental mart
    |-- customer_history SCD Type 2 snapshot
    |
Validation against Snowflake dbt target: dev
```

### Verified GCP results

| Check | Verified result |
|---|---|
| Silver orders | 1,000 |
| Customer profiles | 5,000 |
| Completed orders | 554 |
| Completed gross revenue | $392,826.90 |
| Snowflake–BigQuery daily comparison | 90/90 days matched exactly |
| BigQuery dbt data tests | 10/10 passed |
| Incremental MERGE correction | $100 source change propagated and reversed |
| SCD Type 2 snapshot | Customer bronze-to-platinum history verified |
| Gold table partitioning | Daily partition on `order_date` |
| Filtered-query dry-run estimate before partitioning | 2,160 bytes |
| Filtered-query dry-run estimate after partitioning | 744 bytes |

For the tested date-filtered query, partitioning reduced **estimated bytes
processed by 65.6%** (1,416 bytes). These are BigQuery dry-run estimates,
not measured runtime or dollar savings.

The controlled incremental test changed one synthetic order's gross amount,
confirmed the corresponding Gold daily revenue increased by $100, then
restored the source and reran the incremental MERGE. Revenue returned to
$4,485.95 for March 31, 2026, across six completed orders.

The customer snapshot test changed one synthetic customer from `bronze`
to `platinum`, retaining the previous tier as a historical version.
The BigQuery customer source therefore differs intentionally from the
original Snowflake customer source for that record.

### Run dbt against BigQuery

Requires an existing Google Cloud project, regional GCS bucket, BigQuery
source datasets and tables, installed dbt BigQuery adapter, authenticated
Google Cloud Application Default Credentials, and a locally configured
`retail_analytics` profile with the `bigquery_dev` target.

From the repository's `dbt/` directory:

```bash
dbt debug --target bigquery_dev
dbt run --target bigquery_dev
dbt snapshot --target bigquery_dev
dbt test --target bigquery_dev
```

Snowflake remains accessible through `--target dev`.

**Scope:** The GCP validation used 1,000 synthetic orders. The separate
1,000,000-order benchmark above was conducted with Snowflake, not BigQuery.
Cloud provisioning and source-file loading were performed manually;
they are not yet fully automated in the repository.
