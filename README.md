# Retail Data Engineering Pipeline — Advanced v2 Upgrade

[![Python and PySpark CI](https://github.com/bharadwajchinthala/enterprise-data-engineering-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/bharadwajchinthala/enterprise-data-engineering-pipeline/actions/workflows/ci.yml)

**Python 3.11 · Faker · PySpark · Parquet · Snowflake (stage + COPY INTO) · dbt Core · SCD Type 2 · Airflow · GitHub Actions**

> **Validation status:** The upgraded v2 pipeline completed a local end-to-end **1,000-order / 5,000-customer** run: **5/5 stages in 101.2s**, **14/14 dbt operations** including 10 passing tests, incremental model initial creation and initial SCD2 snapshot. The Snowflake stage + `COPY INTO` path loaded both datasets. **Subsequent-run incremental MERGE behavior, SCD2 attribute change history, the optional Airflow DAG, and 1M-row processing remain unverified.** Do not claim a 1M-row benchmark or a 3-minute runtime without measuring it.

## Architecture

```mermaid
flowchart TD
  A["Python generator<br/>orders + Faker customers"] --> B["CSV files"]
  B --> C["PySpark batch cleaning<br/>deduplication + validation"]
  C --> D["Partitionable Silver Parquet output"]
  D --> E["Snowflake internal stage<br/>PUT → COPY INTO"]
  B --> F["Faker customer profiles"]
  F --> E
  E --> G[("Snowflake RAW.SILVER_ORDERS<br/>and RAW.CUSTOMERS")]
  G --> H["dbt staging views"]
  H --> I[("Incremental daily_sales mart<br/>MERGE by order_date")]
  H --> J[("Customer history snapshot<br/>SCD Type 2")]
  K["Optional Airflow DAG<br/>local stage ordering"] -.-> A
  L["GitHub Actions<br/>Python/PySpark tests"] -.-> C
```

The order flow remains **CSV → PySpark → Parquet → Snowflake stage/COPY INTO → dbt**. A separate synthetic customer profile stream demonstrates Type 2 historical tracking.

## Engineering capabilities

| Feature | Implementation |
|---|---|
| **Scalable generation** | Deterministic CSV writer supports `--count 1000000` without loading 1M Python dictionaries into memory; Faker creates seeded customer profiles |
| **Spark transformation** | Data validation, order-ID deduplication, numeric gross amount and Parquet outputs |
| **Snowflake ingestion** | `PUT` to named internal stages, `COPY INTO` to validated load tables, then replacement of dedicated demo targets |
| **dbt incremental** | `daily_sales` uses `incremental_strategy='merge'`, `unique_key='order_date'` and a 7-day lookback on repeat runs |
| **SCD Type 2** | Customer snapshot tracks changes to name, city, or tier via a dbt `check` snapshot |
| **Orchestration** | Fail-fast CLI runner; optional manually triggered Airflow DAG in `dags/` |
| **Testing / CI** | pytest, Spark test, dbt source/model tests and independent GitHub Actions unit tests |

## Measured 100,000-order benchmark (December 2, 2026)

A local run of `python -m src.run_pipeline --count 100000 --customer-version 2 --full-refresh` finished successfully, processing **100,000 synthetic orders** with **5,000 customer profiles**.

| Metric | Observed result |
|---|---:|
| Full pipeline | 5/5 stages passed |
| End-to-end elapsed time | **75.8 seconds** |
| Synthetic data generation | 0.8 seconds |
| Unit tests | 4 passed; 4.8-second stage |
| PySpark Silver transformation | 100,000 rows; 4.7-second stage |
| Snowflake stage + COPY INTO | 100,000 Silver orders and 5,000 profiles; 18.5-second stage |
| dbt build | 3 models, 1 snapshot, 10 data tests; 14/14 passed; 47.0-second stage |
| Customer snapshot changed rows | 0 (same customer version as previous run) |

The observed runtime includes Snowflake browser authentication and local setup. This is a **synthetic data benchmark**, not a production throughput guarantee. A **1M-row run is not yet verified**.

## Verified results

| Metric | Measured result |
|---|---:|
| Synthetic orders | 1,000 |
| Staging rows | 1,000 |
| Completed orders | 566 |
| Completed order revenue | $412,491.12 |
| Original local pipeline | 5/5 stages, 25.1 seconds |
| Original dbt execution | 2 models + 6 tests, passed |
| Original GitHub Actions run | Passed |

These are **historical v1.0 measurements**. **New v2 small-batch measurement (December 2, 2026):** 1,000 Silver orders + 5,000 customers loaded via Snowflake stage/COPY INTO, 4 Python tests passed, 14/14 dbt operations passed (3 models, 1 snapshot, 10 tests), full local execution 101.2 seconds including browser authentication. These are not million-row benchmarks. All transactions are synthetic.

## Local setup

Prerequisites: Python 3.11, Java 17, `dbt-snowflake`, `pytest`, `Faker`, Snowflake access, and correct database/schema privileges.

```bash
git clone https://github.com/bharadwajchinthala/enterprise-data-engineering-pipeline.git
cd enterprise-data-engineering-pipeline
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Use `sql/setup.sql` to create `RETAIL_PORTFOLIO.RAW`; configure `~/.dbt/profiles.yml` under profile `retail_analytics` with target schema `DBT_DEV`. The snapshot additionally needs CREATE SCHEMA privilege for `DBT_SNAPSHOTS`.

Copy `.env.example` to a local ignored `.env`, enter your Snowflake connection properties and never commit it. For browser authentication supported by your Snowflake account: `SNOWFLAKE_AUTHENTICATOR=OAUTH_AUTHORIZATION_CODE`.

### Safe validation before attempting one million orders

Run a small batch first with a **full refresh**, because the original `daily_sales` model was created as a nonincremental table and the generator redistributes orders across past dates:

```bash
set -a
source .env
set +a
python -m pip install -r requirements.txt
python -m src.run_pipeline --count 1000 --full-refresh
```

This executes generation, pytest, PySpark, stage/COPY INTO loading, and dbt build including the new snapshot. Confirm the output and Snowflake counts before increasing the batch size.

### Scale up after the small run passes

```bash
python -m src.run_pipeline --count 1000000 --full-refresh
```

The full refresh is important when changing from 1,000 to 1,000,000 generated orders, because the dataset rewrites historical dates. The incremental model's **7-day lookback** is intended for regular append-like time progression; late changes to older dates require a full refresh. The dataset size and runtime must be measured rather than advertised in advance. The larger dataset may consume Snowflake credits and Mac memory/disk.

### Demonstrate SCD Type 2 customer history

After a baseline run with `--customer-version 1`, execute a second run with `--customer-version 2` **using the same order count**:

```bash
python -m src.run_pipeline --count 1000 --customer-version 2
```

The generator deliberately changes the customer tier to `platinum` for every twentieth profile. dbt's `customer_history` snapshot should preserve the earlier versions of changed customers and add the new versions. Run the baseline first; a single snapshot run alone cannot demonstrate historical changes.

### Verify in Snowflake

```sql
SELECT COUNT(*) FROM RETAIL_PORTFOLIO.RAW.SILVER_ORDERS;
SELECT COUNT(*) FROM RETAIL_PORTFOLIO.RAW.CUSTOMERS;
SELECT COUNT(*) FROM RETAIL_PORTFOLIO.DBT_DEV.DAILY_SALES;
SELECT COUNT(*) FROM RETAIL_PORTFOLIO.DBT_SNAPSHOTS.CUSTOMER_HISTORY;
SELECT CUSTOMER_ID, CUSTOMER_TIER, DBT_VALID_FROM, DBT_VALID_TO
FROM RETAIL_PORTFOLIO.DBT_SNAPSHOTS.CUSTOMER_HISTORY
WHERE CUSTOMER_ID = 'CUST000020'
ORDER BY DBT_VALID_FROM;
```

## Optional Airflow DAG

The example in [`dags/retail_batch_pipeline.py`](dags/retail_batch_pipeline.py) runs generation → tests → PySpark → Snowflake bulk loading → dbt. **Airflow is not installed by the base requirements or required for the CLI runner.** Install and configure an Airflow version compatible with Python 3.11 in an isolated environment, mount this project and virtual environment at `RETAIL_PROJECT_ROOT`, and provide credentials securely to the worker. `schedule=None` avoids automatic Snowflake spending; trigger manually when testing.

## Repository files

- [`src/generate_data.py`](src/generate_data.py): million-scale synthetic orders + Faker customer profiles
- [`src/transform_orders.py`](src/transform_orders.py): Spark transformation to Parquet
- [`src/load_bulk_snowflake.py`](src/load_bulk_snowflake.py): PUT and COPY INTO ingest
- [`src/run_pipeline.py`](src/run_pipeline.py): local stage runner with optional `--full-refresh`
- [`dbt/models/marts/daily_sales.sql`](dbt/models/marts/daily_sales.sql): incremental mart
- [`dbt/snapshots/customer_history.sql`](dbt/snapshots/customer_history.sql): SCD Type 2 snapshot
- [`dags/retail_batch_pipeline.py`](dags/retail_batch_pipeline.py): optional Airflow orchestration
- [`.github/workflows/ci.yml`](.github/workflows/ci.yml): credential-free GitHub CI

## Limitations and safety

- The synthetic 1M-order dataset is not a real enterprise workload; scale alone is not evidence of production performance.
- This demo **replaces** the dedicated Silver and customer current-state tables on each run. It does not implement source CDC, production-safe exactly-once ingestion, or a transactional swap of both tables together.
- Daily sales uses a trailing 7-day incremental refresh window. Reprocess rewritten historical data with `--full-refresh`.
- Do not run overlapping pipeline executions, and use a private Snowflake project/database; the bulk loader creates stages and replaces designated demo tables.
- The optional Airflow DAG is **not validated as a deployed scheduler**.
- GitHub CI runs Python/PySpark unit tests; **live Snowflake ingestion and dbt validation must be performed manually**.
- Never commit credentials, personal customer data or Snowflake tokens.

**Status of v2:** two consecutive small-batch pipeline executions and a 100,000-order full-refresh benchmark passed (December 2, 2026). Second run: 5/5 stages in 44.9s, 14/14 dbt operations; dbt snapshot identified 250 changed customer profiles. Verified `CUST000020` has preserved historical `bronze` and current `platinum` SCD2 records. The incremental sales model also ran successfully on the second execution (8 rows affected), but changed-sales correctness has not been separately exercised. Million-order benchmark and Airflow execution remain unverified.
