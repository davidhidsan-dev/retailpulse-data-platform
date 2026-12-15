# RetailPulse — E-commerce Data Engineering Platform

![CI](https://github.com/davidhidsan-dev/retailpulse-data-platform/actions/workflows/ci.yml/badge.svg)

[Versión en español](README.md)

Data Engineering portfolio project with an end-to-end e-commerce batch pipeline and a first Kafka-based web-event vertical.

The focus is on building reproducible, traceable and technically solid local workflows rather than replicating a production-scale platform.

## Problem simulated

An e-commerce company has operational data spread across customers, products, inventory, orders, order items and payments. Before it can be analyzed, that data needs to be extracted, stored in layers, validated, loaded into a warehouse and transformed into useful analytical models.

RetailPulse reproduces that process with controlled relational synthetic data.

## Current status

**RetailPulse v2.1 — Local PySpark** · [Latest release](https://github.com/davidhidsan-dev/retailpulse-data-platform/releases/latest)

Included:

- synthetic e-commerce data generation.
- PostgreSQL operational source.
- local data lake with `raw`, `bronze`, `silver`, `rejected` and `audit` layers.
- Python ingestion from PostgreSQL.
- data quality validation with rejected records.
- deterministic bad-data demo mode.
- `silver` loading into PostgreSQL `warehouse_source`.
- dbt staging and mart models.
- dbt tests for keys, accepted values and relationships.
- optional local Airflow orchestration.
- Python producer and consumer for web events through a local three-broker Kafka cluster.
- raw JSONL event storage with topic, partition, offset, timestamp and key.
- a dead letter queue (DLQ) for messages the consumer cannot store in raw.
- raw-to-bronze Parquet event conversion with ingestion metadata.
- bronze event validation with silver, rejected and audit outputs.
- incremental, idempotent silver-event loading into `warehouse_source.web_events`.
- dbt models `stg_web_events`, `fact_web_events` and `fact_web_sessions`.
- local PySpark analysis of web activity on previously purchased products, with an optional pandas comparison.
- unit tests and a reduced real-PostgreSQL and dbt run in GitHub Actions.

v1.0 covers the complete batch pipeline. v2.0 extends the Kafka flow from production and consumption through quality, warehouse and dbt marts.

v2.1 joins purchases and web events directly from approved silver Parquet files, independently of the warehouse.

## Architecture

```text
Batch:     PostgreSQL → Python → raw/bronze → quality → silver → warehouse → dbt
Streaming: web events → Kafka → consumer → raw → bronze → quality → silver → warehouse → dbt
                                                               └→ rejected/audit
PySpark:   batch silver + event silver → local[2] → Parquet (data/analytics/)
```

Airflow does not transform data. It only coordinates existing Python and dbt commands.

More detail: [`docs/architecture.md`](docs/architecture.md).

## Visual evidence

### Airflow batch v1.0 orchestration

![RetailPulse DAG in Airflow](dashboards/screenshots/airflow_dag_en.png)

The v2.0 streaming vertical runs manually and is not yet part of this DAG.

### dbt model lineage in v2.0

![RetailPulse lineage in dbt](dashboards/screenshots/dbt_lineage.png)

The lineage includes the batch models together with `stg_web_events`, `fact_web_events` and `fact_web_sessions`.

## Stack

- Python
- pandas
- PostgreSQL
- SQLAlchemy
- Parquet / pyarrow
- dbt-postgres
- local Apache Airflow
- local Apache Kafka
- Docker Compose
- Local PySpark and Java 17 (optional)
- pytest
- GitHub Actions
- SQL

## What this project demonstrates

- Layered batch pipeline design with execution traceability.
- Clear separation between ingestion, quality, modeling and orchestration.
- Explicit handling of valid, rejected and audit outputs.
- Dimensional modeling with facts and dimensions built from previously validated data.
- Controlled reruns and practical idempotency through partitions and replace-based loads.
- Use of tests and documentation to define technical and analytical contracts.

## Quick execution

Requires Python 3.11. Prepare the environment:

```bash
cp .env.example .env
pip install -r requirements.txt
cp dbt/profiles.yml.example dbt/profiles.yml
```

PowerShell:

```powershell
Copy-Item .env.example .env
python -m pip install -r requirements.txt
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
```

Start PostgreSQL and run the manual flow:

```bash
make up
make init-db
make seed-db
make ingest-lake LOAD_DATE=YYYY-MM-DD
make quality LOAD_DATE=YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

Run a finite streaming demo:

The PostgreSQL source must be running, initialized and seeded because the producer uses real IDs from `customers` and `products`. The six batch tables must also be loaded into `warehouse_source` before running dbt, because the dbt project builds batch and streaming models together. The topic uses three partitions, replication factor three and distributes sessions through `session_id`. The demo assumes one synthetic dataset generation: changing the customer/product seed or volume also requires resetting the streaming history.

```bash
make up
make init-db
make seed-db
make ingest-lake LOAD_DATE=2026-01-01
make quality LOAD_DATE=2026-01-01
make load-warehouse LOAD_DATE=2026-01-01
make kafka-up
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20
make bronze-events EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
make kafka-down
```

To demonstrate rejected records without changing the normal run: `make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=<source_run_id>`.

The consumer exposes the `run_id` in the raw filename; reuse it in bronze, quality and warehouse to reprocess that exact batch without publishing it again. For a new Kafka batch, use an unused `EVENT_SEED`: do not reuse the same seed with another `EVENT_COUNT`, because it could repeat `event_id` values with different content. Run `make kafka-reset` before an isolated consumer-group or failover demo; it removes only local Kafka messages, offsets and containers.

To change the batch dataset seed or customer/product counts, start a clean full demo with `make reset-demo`. The reset removes containers, Docker volumes, generated lake data (except `data/analytics/`) and dbt artifacts; it does not remove code, `.env`, `.venv`, documentation or screenshots.

More detail: [`docs/streaming.md`](docs/streaming.md).

`ingest-lake`, `quality` and `load-warehouse` accept `LOAD_DATE`; when omitted, they use the current UTC date. Their corresponding Python modules also accept `--load-date`.

## Airflow execution

Airflow is optional and intended for local development.

```bash
make airflow-up
make airflow-ps
make airflow-logs
```

Open:

```text
http://localhost:8080
```

Manually trigger the DAG:

```text
retailpulse_batch_pipeline
```

Optional configuration:

```json
{
  "load_date": "YYYY-MM-DD"
}
```

Stop Airflow:

```bash
make airflow-down
```

More detail: [`docs/orchestration.md`](docs/orchestration.md).

## Data quality and rejected records

Quality validation reads `bronze`, applies completeness, uniqueness, domain, amount and foreign-key checks, and separates:

```text
bronze
    ├── silver   → warehouse → dbt → marts
    ├── rejected → diagnosis / audit / possible reprocessing
    └── audit    → summary by table and run
```

Rejected records keep the original columns and add:

- `quality_run_id`
- `quality_checked_at`
- `rejection_reason`

Rejected records do not feed marts to avoid contaminating business metrics.

More detail: [`docs/data_quality.md`](docs/data_quality.md).

## Quality demo

Because the normal synthetic source is consistent, a run can produce zero rejected records. That is expected.

To demonstrate the rejection path in a controlled way:

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD
```

By default, it creates and validates a demo partition dated `2099-01-01`.

## Analytical model

dbt builds:

Staging:

- `stg_customers`
- `stg_products`
- `stg_inventory`
- `stg_orders`
- `stg_order_items`
- `stg_payments`
- `stg_web_events`

Marts:

- `dim_customer`
- `dim_product`
- `dim_date`
- `fact_sales`
- `fact_inventory`
- `fact_web_events`
- `fact_web_sessions`

`fact_sales` is at order-item grain (`order_item_id`), `fact_inventory` at product grain (`product_id`), `fact_web_events` at event grain (`event_id`) and `fact_web_sessions` at session grain (`session_id`).

More detail: [`docs/warehouse_model.md`](docs/warehouse_model.md).

## Repository structure

```text
.
├── dags/                         # Airflow DAG
├── data/                         # Local lake layers, generated data ignored by Git
├── dbt/                          # dbt project
├── docs/                         # Technical documentation
├── sql/                          # Source and warehouse schema SQL
├── src/
│   ├── spark/                    # Web activity and prior purchases
│   ├── ingest/                   # PostgreSQL → lake ingestion
│   ├── streaming/                # Kafka event model, producer and consumer
│   ├── quality/                  # Quality, rejected records and demo
│   ├── synthetic_data/           # Synthetic generation
│   ├── utils/                    # Config, paths and database helpers
│   └── warehouse/                # Silver → warehouse loading
├── tests/                        # Unit and integration tests
├── docker-compose.yml            # Selectable PostgreSQL, Airflow and Kafka services
├── Dockerfile.airflow
├── constraints.txt               # Exact resolution tested on Python 3.11
├── Makefile
├── requirements-spark.txt
└── requirements.txt
```

## Technical documentation

- [`docs/architecture.md`](docs/architecture.md)
- [`docs/source_model.md`](docs/source_model.md)
- [`docs/ingestion.md`](docs/ingestion.md)
- [`docs/data_quality.md`](docs/data_quality.md)
- [`docs/data_dictionary.md`](docs/data_dictionary.md)
- [`docs/idempotency.md`](docs/idempotency.md)
- [`docs/warehouse_model.md`](docs/warehouse_model.md)
- [`docs/limitations.md`](docs/limitations.md)
- [`docs/orchestration.md`](docs/orchestration.md)
- [`docs/streaming.md`](docs/streaming.md)
- [`docs/spark_local.md`](docs/spark_local.md)
- [`docs/runbook.md`](docs/runbook.md)
- [`docs/technical_decisions.md`](docs/technical_decisions.md)

## Development note

This project was developed with support from Codex as a programming and learning assistant. It was used to compare technical decisions, debug issues, review alternatives, and speed up implementation and documentation tasks.

The pipeline architecture, project scope, result validation, final decisions, and code review were worked through deliberately during development.

## Limitations

- The data is synthetic.
- The batch pipeline and first streaming vertical are local.
- Kafka uses three brokers to demonstrate local replication and failover, without claiming production operations.
- Batch tables use full refresh / replace; `warehouse_source.web_events` uses idempotent append by `event_id`.
- There is no CDC or incremental dbt model.
- The current scope does not include a dashboard.
- Airflow is local/dev only.
- There are no SCDs or semantic metrics layer.
- CI runs the reduced batch pipeline and idempotent streaming load against real PostgreSQL, followed by `dbt build`; the Kafka broker and Airflow are validated separately in local development.
- Rejected records are kept in the lake, not analytical marts.

## Local PySpark (v2.1)

The analysis joins PostgreSQL and Kafka silver Parquet files to determine whether the customer had already bought the product when the event occurred. Only payments before the event count (`payment_date < occurred_at`). The output is stored in `data/analytics/purchase_activity/`.

It runs in a separate environment with Java 17 and `requirements-spark.txt`. The `--compare-pandas` option compares results and timings for both engines. CI includes a separate `spark-local` job.

Example, setup and commands: [local PySpark](docs/spark_local.md).
