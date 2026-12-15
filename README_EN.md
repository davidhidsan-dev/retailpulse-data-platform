# RetailPulse — E-commerce Data Engineering Platform

![CI](https://github.com/davidhidsan-dev/retailpulse-data-platform/actions/workflows/ci.yml/badge.svg)

[Versión en español](README.md)

**[RetailPulse v2.1](https://github.com/davidhidsan-dev/retailpulse-data-platform/releases/tag/v2.1)** · [Architecture](docs/architecture.md) · [Runbook](docs/runbook.md)

What does a customer do after buying a product? An online store records payments in one system and visits in another. RetailPulse brings those histories together to analyze sales and browsing without mistaking a return visit for another purchase.

The project runs locally on synthetic data. By default, Python generates a store with 2,000 customers, 300 products and 10,000 orders. Web events use customers and products from that store and also support anonymous visitors.

## Questions the project answers

| Question | Where to look |
|---|---|
| Which products are in an order and how much is each line worth? | `fact_sales` in the [PostgreSQL and dbt warehouse](docs/warehouse_model.md). |
| How many sessions include at least one add-to-cart action? | `fact_web_sessions`, built from [Kafka events](docs/streaming.md). |
| When someone views a product, have they bought it before? | [Local PySpark](docs/spark_local.md) matches events to earlier payments for the same customer and product. |

For example, if a customer buys the same book twice and then visits its product page, the result is **one view after a purchase**. The analysis counts events, not combinations of views and orders.

## How data reaches the analysis

The batch pipeline extracts six PostgreSQL tables. A Kafka consumer can capture browsing events independently. Both pipelines preserve the source data and publish records that pass quality checks as Parquet files in **silver**.

From silver, you can load PostgreSQL and build SQL models with dbt, or run PySpark directly on selected files. Spark does not require a warehouse load.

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
