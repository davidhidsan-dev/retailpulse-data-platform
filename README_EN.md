# RetailPulse — E-commerce Data Engineering Platform

![CI](https://github.com/davidhidsan-dev/retailpulse-data-platform/actions/workflows/ci.yml/badge.svg)

[Versión en español](README.md)

**[Latest release: v2.2](https://github.com/davidhidsan-dev/retailpulse-data-platform/releases/tag/v2.2)** · [v2.3 in review: Delta Lake](docs/delta_lake.md) · [Architecture](docs/architecture.md) · [Runbook](docs/runbook.md)

RetailPulse is an **end-to-end data engineering platform** for e-commerce. It combines batch ingestion of transactional data with streaming web events. It validates both sources and turns them into analytical models for studying sales and browsing behavior.

The project runs locally on synthetic data. By default, Python generates a store with 2,000 customers, 300 products and 10,000 orders. Web events use customers and products from that store and also support anonymous visitors.

## Questions the project answers

| Question | Where to look |
|---|---|
| Which products are in an order and how much is each line worth? | `fact_sales` in the [PostgreSQL and dbt warehouse](docs/warehouse_model.md). |
| How many sessions include at least one add-to-cart action? | `fact_web_sessions`, built from [Kafka events](docs/streaming.md). |
| When someone views a product, have they bought it before? | [PySpark](docs/spark_local.md) matches events to earlier payments for the same customer and product. |
| How did a new batch of visits change the report? | [Delta Lake](docs/delta_lake.md) lets you compare two versions of the Gold table. |

For example, if a customer buys the same book twice and then visits its product page, the result is **one view after a purchase**. The analysis counts events, not combinations of views and orders.

With **100 million synthetic events**, local Spark and [Spark Standalone](docs/spark_standalone.md) produced the same summary. In a separate test with one million events, we stopped one worker mid-query. The other worker finished the query with the same result.

## Technology stack

| Technology | Role in RetailPulse |
|---|---|
| PostgreSQL | Stores the six operational tables and the warehouse in separate schemas. |
| Apache Kafka | Partitions web events by session and retains unprocessable messages in a dead letter queue (DLQ). |
| Python and pandas | Extract data, apply quality rules and record rejected rows with their reasons. |
| Parquet and PyArrow | Preserve data types in the local lake: `bronze` holds data before validation and `silver` holds approved records. |
| SQL and dbt | Build and test warehouse dimensions and fact tables. |
| Apache Spark (PySpark) | Matches visits to payments directly from `silver`, bypassing the warehouse. |
| Delta Lake | Publishes the Gold summary in one transaction and keeps a history of changes. |
| Apache Airflow | Orchestrates the batch pipeline and tracks logs and retries for each task. |
| Docker Compose | Starts PostgreSQL, Airflow and the local Kafka and Spark clusters. |
| pytest and GitHub Actions | pytest checks pipeline behavior. GitHub Actions runs the tests and audits dependencies. |

## First run

You need Python 3.11, Docker Compose and Make. Follow the [initial setup](docs/runbook.md) to create the environment, configure `.env` and prepare the dbt profile. From the project root:

```bash
make up
make ps
```

Once PostgreSQL is `healthy`, run the batch pipeline. The date below is an example load label. **`make seed-db` replaces the contents of all six store tables**; use a demo database.

```bash
make init-db
make seed-db
make ingest-lake LOAD_DATE=2026-01-01
make quality LOAD_DATE=2026-01-01
make load-warehouse LOAD_DATE=2026-01-01
make dbt-run
make dbt-test
```

Check the `dbt-test` results and query `analytics.fact_sales` in PostgreSQL. Web models can be empty until you load events.

- **Add browsing data:** continue with the [20-event demo](docs/streaming.md). To reprocess an existing batch, reuse its `run_id` without publishing it again.
- **Combine browsing and purchases:** the [PySpark example](docs/spark_local.md) covers the separate Java 17 environment, expected output and comparison with pandas.
- **Inspect rejected records:** the [quality demo](docs/data_quality.md) introduces controlled errors without changing the source partition.

## Execution and lineage

The Airflow DAG coordinates the seven batch tasks. Kafka and Spark run separately.

![RetailPulse DAG in Airflow](dashboards/screenshots/airflow_dag_en.png)

The dbt lineage graph shows the sources and views each model depends on. The Spark summary is absent because it reads silver directly.

![RetailPulse lineage in dbt](dashboards/screenshots/dbt_lineage.png)

[GitHub Actions](.github/workflows/ci.yml) runs pytest, a PostgreSQL integration and `dbt build`, Spark tests and dependency audits. The dead letter queue (DLQ) integration test requires three local Kafka brokers.

## Further reading

- **Sources:** [store data model](docs/source_model.md), [ingestion](docs/ingestion.md) and [data dictionary](docs/data_dictionary.md).
- **Operations:** [Airflow](docs/orchestration.md), [reruns and idempotency](docs/idempotency.md) and [runbook](docs/runbook.md).
- **Design:** [technical decisions](docs/technical_decisions.md) and [limitations](docs/limitations.md). Results describe the simulation, not a real business.

Codex assisted with comparing alternatives, debugging and reviewing code and documentation.
