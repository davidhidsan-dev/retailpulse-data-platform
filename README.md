# RetailPulse — E-commerce Data Engineering Platform

![CI](https://github.com/davidhidsan-dev/retailpulse-data-platform/actions/workflows/ci.yml/badge.svg)

[English version](README_EN.md)

Proyecto de portfolio de Data Engineering con un pipeline batch de e-commerce de extremo a extremo y una primera vertical de eventos web con Kafka.

El foco está en construir flujos reproducibles, trazables y técnicamente sólidos en local, no en replicar una plataforma productiva a escala.

## Qué problema simula

Una empresa de e-commerce tiene datos operacionales repartidos en clientes, productos, inventario, pedidos, líneas de pedido y pagos. Antes de poder analizarlos, esos datos deben extraerse, almacenarse por capas, validarse, cargarse en un warehouse y transformarse en modelos analíticos útiles.

RetailPulse reproduce ese proceso con datos sintéticos relacionales y controlados.

## Estado actual

**RetailPulse v2.1 — PySpark local** · [Última versión publicada](https://github.com/davidhidsan-dev/retailpulse-data-platform/releases/latest)

Incluye:

- generación sintética de datos e-commerce.
- PostgreSQL como fuente operacional.
- data lake local con capas `raw`, `bronze`, `silver`, `rejected` y `audit`.
- ingesta Python desde PostgreSQL.
- validación de calidad con rejected records.
- modo demo de anomalías controladas.
- carga de `silver` a `warehouse_source` en PostgreSQL.
- modelos dbt de staging y marts.
- tests dbt sobre claves, dominios y relaciones.
- orquestación local opcional con Airflow.
- producer y consumer Python para eventos web mediante un cluster Kafka local de tres brokers.
- almacenamiento de eventos raw como JSONL con topic, partition, offset, timestamp y key.
- envío a una cola de mensajes no procesables (DLQ) cuando el consumidor no puede guardar el evento en raw.
- conversión de eventos raw a bronze Parquet con metadatos de ingesta.
- validación de eventos bronze con salidas silver, rejected y audit.
- carga incremental e idempotente de eventos silver en `warehouse_source.web_events`.
- modelos dbt `stg_web_events`, `fact_web_events` y `fact_web_sessions`.
- análisis de actividad web sobre productos comprados previamente con PySpark local y comparación opcional con pandas.
- tests unitarios y un recorrido reducido con PostgreSQL real y dbt en GitHub Actions.

La v1.0 cubre el pipeline batch completo. La v2.0 extiende el flujo Kafka desde producción y consumo hasta calidad, warehouse y marts dbt.

La v2.1 cruza las compras y los eventos web directamente desde los Parquet aprobados de silver, sin depender del warehouse.

## Arquitectura

```text
Batch:     PostgreSQL → Python → raw/bronze → quality → silver → warehouse → dbt
Streaming: web events → Kafka → consumer → raw → bronze → quality → silver → warehouse → dbt
                                                               └→ rejected/audit
PySpark:   batch silver + event silver → local[2] → Parquet (data/analytics/)
```

Airflow no transforma datos. Solo coordina comandos Python y dbt ya existentes.

Más detalle: [`docs/architecture.md`](docs/architecture.md).

## Evidencia visual

### Orquestación batch v1.0 en Airflow

![DAG de RetailPulse en Airflow](dashboards/screenshots/airflow_dag.png)

La vertical streaming v2.0 se ejecuta manualmente y todavía no forma parte de este DAG.

### Linaje de modelos dbt en v2.0

![Linaje de RetailPulse en dbt](dashboards/screenshots/dbt_lineage.png)

El linaje incluye tanto los modelos batch como `stg_web_events`, `fact_web_events` y `fact_web_sessions`.

## Stack

- Python
- pandas
- PostgreSQL
- SQLAlchemy
- Parquet / pyarrow
- dbt-postgres
- Apache Airflow local
- Apache Kafka local
- Docker Compose
- PySpark local y Java 17 (opcionales)
- pytest
- GitHub Actions
- SQL

## Qué demuestra

- Diseño de un pipeline batch por capas con trazabilidad de ejecución.
- Separación clara entre ingesta, calidad, modelado y orquestación.
- Gestión explícita de registros válidos, rechazados y auditoría.
- Modelado dimensional con hechos y dimensiones construidos a partir de datos previamente validados.
- Reejecución controlada e idempotencia práctica mediante particiones y cargas replace.
- Uso de tests y documentación para definir contratos técnicos y analíticos.

## Ejecución rápida

Requiere Python 3.11. Preparar entorno:

```bash
cp .env.example .env
pip install -r requirements.txt
cp dbt/profiles.yml.example dbt/profiles.yml
```

En PowerShell:

```powershell
Copy-Item .env.example .env
python -m pip install -r requirements.txt
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
```

Levantar PostgreSQL y ejecutar el flujo manual:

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

Ejecutar una demo finita de streaming:

La fuente PostgreSQL debe estar levantada, inicializada y poblada porque el productor utiliza IDs reales de `customers` y `products`. Antes de ejecutar dbt también deben cargarse las seis tablas batch en `warehouse_source`, ya que el proyecto dbt construye conjuntamente los modelos batch y streaming. El topic usa tres particiones, factor de replicación tres y distribuye las sesiones mediante `session_id`. La demo presupone una única generación sintética: si se cambia la seed o el volumen de clientes/productos, debe reiniciarse también el histórico streaming.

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

Para demostrar rejected records sin alterar el lote normal: `make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=<source_run_id>`.

El consumer muestra el `run_id` dentro del nombre del fichero raw; reutilízalo en bronze, calidad y warehouse para reprocesar exactamente ese lote sin volver a publicarlo. Para un lote Kafka nuevo usa una `EVENT_SEED` no utilizada: no reutilices la misma seed cambiando `EVENT_COUNT`, porque podría repetir `event_id` con otro contenido. Usa `make kafka-reset` antes de una demo aislada de consumer groups o failover; elimina únicamente los mensajes, offsets y contenedores Kafka locales.

Para cambiar la semilla o el número de clientes/productos del dataset batch, comienza una demo completa limpia con `make reset-demo`. El reinicio elimina contenedores, volúmenes Docker, datos generados del lake (excepto `data/analytics/`) y artefactos dbt; no elimina código, `.env`, `.venv`, documentación ni capturas.

Más detalle: [`docs/streaming.md`](docs/streaming.md).

`ingest-lake`, `quality` y `load-warehouse` aceptan `LOAD_DATE`; si se omite, usan la fecha UTC actual. Los módulos Python correspondientes también aceptan `--load-date`.

## Ejecución con Airflow

Airflow es opcional y está pensado para desarrollo local.

```bash
make airflow-up
make airflow-ps
make airflow-logs
```

Abrir:

```text
http://localhost:8080
```

Ejecutar manualmente el DAG:

```text
retailpulse_batch_pipeline
```

Configuración opcional:

```json
{
  "load_date": "YYYY-MM-DD"
}
```

Detener Airflow:

```bash
make airflow-down
```

Más detalle: [`docs/orchestration.md`](docs/orchestration.md).

## Calidad de datos y rejected records

La validación lee `bronze`, aplica reglas de completitud, unicidad, dominios, importes y claves foráneas, y separa:

```text
bronze
    ├── silver   → warehouse → dbt → marts
    ├── rejected → diagnóstico / auditoría / posible reproceso
    └── audit    → resumen por tabla y ejecución
```

Los registros rechazados conservan las columnas originales y añaden:

- `quality_run_id`
- `quality_checked_at`
- `rejection_reason`

Rejected no alimenta los marts para evitar contaminar las métricas de negocio.

Más detalle: [`docs/data_quality.md`](docs/data_quality.md).

## Modo demo de calidad

Como la fuente sintética normal es consistente, una ejecución puede producir cero rejected records. Eso es correcto.

Para demostrar de forma controlada el circuito de rechazo:

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD
```

Por defecto crea y valida una partición demo con fecha `2099-01-01`.

## Modelo analítico

dbt construye:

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

`fact_sales` tiene grano de línea de pedido (`order_item_id`), `fact_inventory` de producto (`product_id`), `fact_web_events` de evento (`event_id`) y `fact_web_sessions` de sesión (`session_id`).

Más detalle: [`docs/warehouse_model.md`](docs/warehouse_model.md).

## Estructura del repositorio

```text
.
├── dags/                         # DAG de Airflow
├── data/                         # Capas locales del lake, datos ignorados por Git
├── dbt/                          # Proyecto dbt
├── docs/                         # Documentación técnica
├── sql/                          # SQL de esquemas fuente y warehouse
├── src/
│   ├── spark/                    # Actividad web y compras anteriores
│   ├── ingest/                   # Ingesta PostgreSQL → lake
│   ├── streaming/                # Producer, consumer y modelo de eventos Kafka
│   ├── quality/                  # Calidad, rejected y demo
│   ├── synthetic_data/           # Generación sintética
│   ├── utils/                    # Configuración, rutas y base de datos
│   └── warehouse/                # Carga silver → warehouse
├── tests/                        # Tests unitarios y de integración
├── docker-compose.yml            # PostgreSQL, Airflow y Kafka seleccionables
├── Dockerfile.airflow
├── constraints.txt               # Resolución exacta probada en Python 3.11
├── Makefile
├── requirements-spark.txt
└── requirements.txt
```

## Documentación técnica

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

## Nota sobre el desarrollo

Este proyecto se ha desarrollado con apoyo de Codex como asistente de programación y aprendizaje. Se ha utilizado para contrastar decisiones técnicas, depurar errores, revisar alternativas y acelerar tareas de implementación y documentación.

La arquitectura del pipeline, el alcance del proyecto, la validación de resultados, las decisiones finales y la revisión del código se han trabajado de forma consciente durante el desarrollo.

## Limitaciones

- Los datos son sintéticos.
- El pipeline batch y la primera vertical streaming son locales.
- Kafka usa tres brokers para demostrar replicación y failover local, sin pretender una operación productiva.
- Las tablas batch usan full refresh / replace; `warehouse_source.web_events` usa append idempotente por `event_id`.
- No hay CDC ni modelos dbt incrementales.
- El alcance actual no incluye dashboard.
- Airflow es local/dev.
- No hay SCD ni capa semántica de métricas.
- CI ejecuta el pipeline batch reducido y la carga streaming idempotente con PostgreSQL real, además de `dbt build`; el broker Kafka y Airflow se validan por separado en local.
- Rejected se conserva en el lake, no en marts analíticos.

## PySpark local (v2.1)

El análisis cruza los Parquet de silver de PostgreSQL y Kafka para comprobar si el cliente ya había comprado el producto en el momento del evento. Solo cuentan pagos anteriores al evento (`payment_date < occurred_at`). El resultado se guarda en `data/analytics/purchase_activity/`.

Se ejecuta en un entorno independiente con Java 17 y `requirements-spark.txt`. La opción `--compare-pandas` compara los resultados y tiempos de ambos motores. La CI incluye un job independiente, `spark-local`.

Ejemplo, instalación y comandos: [PySpark local](docs/spark_local.md).
