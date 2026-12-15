# Runbook / Guía de ejecución

## ES — Objetivo

Este documento resume cómo ejecutar RetailPulse en local, validar resultados y resolver errores comunes.

## ES — Requisitos previos

- Python 3.11
- Docker Desktop o Docker Engine
- Docker Compose v2
- Make
- Git

Recomendado:

- entorno virtual de Python.
- PowerShell en Windows o Bash en Linux/macOS.

## ES — Preparación inicial

Desde la raíz del repo:

Los ejemplos de creación son para la primera instalación. Si `.venv`, `.env` o `dbt/profiles.yml` ya existen, activa el entorno y conserva su configuración. `YYYY-MM-DD` es un marcador que debes sustituir por una fecha real.

```bash
python -m venv .venv
source .venv/bin/activate
cp .env.example .env
python -m pip install -r requirements.txt
cp dbt/profiles.yml.example dbt/profiles.yml
```

En PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
Copy-Item .env.example .env
python -m pip install -r requirements.txt
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
```

`.env` y `dbt/profiles.yml` no deben subirse a Git.

`requirements.txt` declara las dependencias directas y aplica automáticamente `constraints.txt`, que fija la resolución completa probada con Python 3.11. Las actualizaciones de dependencias deben regenerar las restricciones y superar las pruebas antes de publicarse.

Python, Compose y la versión fijada de dbt leen `.env`. Los comandos dbt del Makefile resuelven `POSTGRES_*` y `DBT_SCHEMA` mediante `env_var()` en el perfil; si una variable no está definida, utilizan el valor de fallback indicado allí. Las variables ya exportadas en la terminal prevalecen sobre `.env`.

## ES — Levantar PostgreSQL

```bash
make up
make ps
```

Espera a que `make ps` muestre PostgreSQL `healthy` antes de ejecutar `make init-db`.

Logs:

```bash
make logs
```

## ES — Pipeline manual completo

```bash
make init-db
make seed-db
make ingest-lake LOAD_DATE=YYYY-MM-DD
make quality LOAD_DATE=YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

Ejemplo:

```bash
make ingest-lake LOAD_DATE=2026-09-07
make quality LOAD_DATE=2026-09-07
make load-warehouse LOAD_DATE=2026-09-07
```

`make seed-db` reemplaza el contenido de las seis tablas fuente. Usa la misma `LOAD_DATE` en ingesta, calidad y warehouse. Si se omite, los tres targets usan la fecha UTC actual.

La carga warehouse conserva las tablas de `warehouse_source` y las vistas staging mientras reemplaza las filas en una transacción; después ejecuta `make dbt-run` y `make dbt-test` para actualizar y validar los marts.

## ES — Flujo streaming hasta dbt

Después de producir y consumir un lote, usa el `run_id` del fichero generado:

```bash
make bronze-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
```

La carga exige audit aprobado y silver coherente con bronze. Repetir `load-events-warehouse` no duplica `event_id`; informa las filas ya existentes como duplicados omitidos. No cargues el `run_id=quality-demo` como dataset normal.

## ES — Análisis con PySpark local (opcional)

Conserva las particiones bronze y silver y sus auditorías después de `quality` y `quality-events`. El análisis lee archivos locales; no necesita que Docker siga activo ni que se haya ejecutado dbt.

Instala Java 17 y prepara el [entorno independiente de PySpark](spark_local.md). En este ejemplo de PowerShell, sustituye `2026-12-09` por la fecha batch y `2026-01-01:demo` por la fecha y el identificador de tu lote de eventos:

```powershell
.\.venv-spark\Scripts\python.exe -m src.spark.run --load-date 2026-12-09 --event-run 2026-01-01:demo --compare-pandas
```

El comando muestra los tiempos de ambos motores y la ruta del resultado. Si los recuentos por grupo difieren, no publica el archivo. Para analizar varios lotes de la misma simulación, repite `--event-run`.

## ES — Ejecución con fechas explícitas

```bash
python -m src.ingest.postgres_to_lake --load-date YYYY-MM-DD
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
python -m src.warehouse.load_silver_to_warehouse --load-date YYYY-MM-DD
```

Usar la misma fecha evita errores de partición. Debe existir bronze antes de validar y silver antes de cargar warehouse. `load_date` etiqueta la extracción completa actual: no filtra pedidos ni recupera un estado histórico de PostgreSQL.

## ES — Tests

```bash
make test
```

Los tests son ligeros y no necesitan levantar Airflow completo.

## ES — Documentación dbt

```bash
make dbt-docs-generate
```

Para servir la documentación:

```bash
cd dbt
dbt docs serve --profiles-dir . --port 8081
```

Abre `http://localhost:8081`. Ese puerto evita el conflicto con Airflow en `8080`. Usa `Ctrl+C` para detener el servidor y vuelve a la raíz antes de continuar con Make.

## ES — Demo de calidad

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD
```

Fecha demo personalizada:

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD DEMO_LOAD_DATE=2099-01-02
```

Resultado esperado:

- se crea una partición bronze demo.
- aparecen rejected records.
- `rejection_reason` explica el motivo.
- audit muestra `warning`.

La fecha de origen debe contener las seis tablas bronze. La demo usa `2099-01-01` por defecto y no debe cargarse como dataset analítico normal.

## ES — Airflow local

```bash
make airflow-up
make airflow-ps
make airflow-logs
```

Abrir:

```text
http://localhost:8080
```

Espera a que Airflow esté saludable, activa el DAG (nace pausado) y pulsa **Trigger DAG**:

```text
retailpulse_batch_pipeline
```

Configuración opcional:

```json
{
  "load_date": "YYYY-MM-DD"
}
```

Detener:

```bash
make airflow-down
```

Este comando ejecuta `docker compose down`: detiene y elimina todos los contenedores del proyecto Compose, incluidos los brokers Kafka si existen. Kafka no usa volúmenes, por lo que sus mensajes se pierden al eliminar los contenedores. Los volúmenes de PostgreSQL y Airflow se conservan. Airflow es local/dev con acceso administrativo sin autenticación. El DAG admite una sola ejecución activa; otra ejecución queda en espera. El DAG regenera la fuente; no lo ejecutes a la vez que el flujo manual, porque comparten datos.

## ES — Limpieza del entorno

`make clean` limpia cachés Python/pytest y conserva `data/` y los volúmenes Docker. `make down` y `make airflow-down` ejecutan el mismo `docker compose down`: conservan los volúmenes de PostgreSQL y Airflow, pero eliminan los contenedores Kafka y sus mensajes. `make kafka-down` solo detiene los brokers y conserva sus mensajes; `make kafka-reset` elimina y recrea únicamente los tres brokers para obtener un topic local vacío, sin tocar PostgreSQL ni el data lake. Los datasets locales y las bases de datos no se eliminan automáticamente.

Para reiniciar intencionadamente toda la demo usa `make reset-demo`. Primero valida que las rutas gestionadas pertenecen al repositorio; después elimina contenedores y volúmenes Compose, vacía las capas generadas de `data/` conservando `.gitkeep` y elimina `dbt/target` y `dbt/logs`. No elimina código, `.env`, `.venv`, documentación, perfiles dbt ni capturas.

El reinicio **no borra `data/analytics/`**. Un resumen de Spark puede corresponder a datos anteriores al reinicio. Antes de utilizarlo, comprueba los metadatos `retailpulse.inputs` o vuelve a ejecutar el análisis con los lotes nuevos.

## ES — Salidas esperadas

```text
data/raw/postgres/<table>/load_date=YYYY-MM-DD/<table>.csv
data/bronze/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
data/audit/quality_runs.parquet
data/audit/streaming_quality_runs.parquet
data/silver/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.parquet
data/analytics/purchase_activity/load_date=YYYY-MM-DD/<selection>.parquet
```

Tablas warehouse:

```text
warehouse_source.customers
warehouse_source.products
warehouse_source.inventory
warehouse_source.orders
warehouse_source.order_items
warehouse_source.payments
warehouse_source.web_events
```

Modelos dbt:

```text
analytics.dim_customer
analytics.dim_product
analytics.dim_date
analytics.fact_sales
analytics.fact_inventory
analytics.fact_web_events
analytics.fact_web_sessions
```

## ES — Errores comunes

### No existe partición bronze

Causa probable: se ejecutó calidad antes de ingesta o con fecha incorrecta.

Solución:

```bash
python -m src.ingest.postgres_to_lake --load-date YYYY-MM-DD
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
```

### No existe partición silver

Causa probable: se ejecutó warehouse antes de calidad.

Solución:

```bash
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
```

### dbt no encuentra `profiles.yml`

Solución:

```bash
cp dbt/profiles.yml.example dbt/profiles.yml
```

En PowerShell:

```powershell
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
```

### `POSTGRES_HOST` incorrecto

Fuera de Docker suele ser:

```text
localhost
```

Dentro de Airflow/Docker debe ser:

```text
postgres
```

### Airflow tarda en arrancar

El primer arranque construye imagen e instala dependencias. Revisar logs:

```bash
make airflow-logs
```

### dbt test falla por relationships

Primero identifica el test fallido y consulta su SQL compilado bajo `dbt/target/compiled/`. Las FK de calidad se validan contra las filas padre aceptadas para silver: si un padre se rechaza, sus hijos también se rechazan en cascada. Si el test falla, revisa rejected y los conteos de los marts antes de volver a cargar una partición silver normal y coherente:

```bash
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

### dbt test falla por accepted_values

Puede haberse cargado una partición corrupta o demo. Cargar silver normal:

```bash
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

---

## EN — Objective

This document summarizes how to run RetailPulse locally, validate outputs and solve common errors.

## EN — Prerequisites

- Python 3.11
- Docker Desktop or Docker Engine
- Docker Compose v2
- Make
- Git

Recommended:

- Python virtual environment.
- PowerShell on Windows or Bash on Linux/macOS.

## EN — Initial setup

From the repository root:

Creation examples are for the first installation. If `.venv`, `.env` or `dbt/profiles.yml` already exist, activate the environment and preserve their configuration. Replace the `YYYY-MM-DD` placeholder with a real date.

```bash
python -m venv .venv
source .venv/bin/activate
cp .env.example .env
python -m pip install -r requirements.txt
cp dbt/profiles.yml.example dbt/profiles.yml
```

PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
Copy-Item .env.example .env
python -m pip install -r requirements.txt
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
```

`.env` and `dbt/profiles.yml` must not be committed.

`requirements.txt` declares direct dependencies and automatically applies `constraints.txt`, which pins the complete resolution tested with Python 3.11. Dependency updates must regenerate the constraints and pass the tests before publication.

Python, Compose and the pinned dbt version read `.env`. The Makefile dbt targets resolve `POSTGRES_*` and `DBT_SCHEMA` through `env_var()` in the profile; when a variable is undefined, they use the fallback declared there. Variables already exported in the shell take precedence over `.env`.

## EN — Start PostgreSQL

```bash
make up
make ps
```

Wait until `make ps` shows PostgreSQL as `healthy` before running `make init-db`.

Logs:

```bash
make logs
```

## EN — Full manual pipeline

```bash
make init-db
make seed-db
make ingest-lake LOAD_DATE=YYYY-MM-DD
make quality LOAD_DATE=YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

Example:

```bash
make ingest-lake LOAD_DATE=2026-09-07
make quality LOAD_DATE=2026-09-07
make load-warehouse LOAD_DATE=2026-09-07
```

`make seed-db` replaces the contents of the six source tables. Use the same `LOAD_DATE` for ingestion, quality and warehouse. If omitted, all three targets use the current UTC date.

The warehouse load preserves the `warehouse_source` tables and staging views while replacing rows in one transaction; then run `make dbt-run` and `make dbt-test` to refresh and validate the marts.

## EN — Streaming flow through dbt

After producing and consuming a batch, use the generated file's `run_id`:

```bash
make bronze-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
```

Loading requires approved audit and silver consistent with bronze. Repeating `load-events-warehouse` does not duplicate `event_id`; it reports existing rows as skipped duplicates. Do not load `run_id=quality-demo` as a normal dataset.

## EN — Local PySpark analysis (optional)

Keep the bronze and silver partitions and their audits after `quality` and `quality-events`. The analysis reads local files. Docker need not be running and dbt is not a prerequisite.

Install Java 17 and set up the [separate PySpark environment](spark_local.md). In this PowerShell example, replace `2026-12-09` with the batch date and `2026-01-01:demo` with your event date and run ID:

```powershell
.\.venv-spark\Scripts\python.exe -m src.spark.run --load-date 2026-12-09 --event-run 2026-01-01:demo --compare-pandas
```

The command prints both timings and the output path. If counts differ for any group, it does not publish the file. Repeat `--event-run` to include multiple runs from the same simulation.

## EN — Explicit-date execution

```bash
python -m src.ingest.postgres_to_lake --load-date YYYY-MM-DD
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
python -m src.warehouse.load_silver_to_warehouse --load-date YYYY-MM-DD
```

Use the same date to avoid partition errors. Bronze must exist before validation and silver before warehouse loading. `load_date` labels the current full extraction; it does not filter orders or retrieve a historical PostgreSQL state.

## EN — Tests

```bash
make test
```

The tests are lightweight and do not require a full Airflow deployment.

## EN — dbt documentation

```bash
make dbt-docs-generate
```

To serve docs:

```bash
cd dbt
dbt docs serve --profiles-dir . --port 8081
```

Open `http://localhost:8081`. This port avoids a conflict with Airflow on `8080`. Stop the server with `Ctrl+C` and return to the repository root before continuing with Make.

## EN — Quality demo

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD
```

Custom demo date:

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD DEMO_LOAD_DATE=2099-01-02
```

Expected result:

- a demo bronze partition is created.
- rejected records are produced.
- `rejection_reason` explains why.
- audit shows `warning`.

The source date must contain all six bronze tables. The demo defaults to `2099-01-01` and must not be loaded as the normal analytical dataset.

## EN — Local Airflow

```bash
make airflow-up
make airflow-ps
make airflow-logs
```

Open:

```text
http://localhost:8080
```

Wait until Airflow is healthy, enable the DAG (initially paused) and select **Trigger DAG**:

```text
retailpulse_batch_pipeline
```

Optional config:

```json
{
  "load_date": "YYYY-MM-DD"
}
```

Stop:

```bash
make airflow-down
```

This command runs `docker compose down`: it stops and removes every container in the Compose project, including Kafka brokers when present. Kafka does not use volumes, so its messages are lost when those containers are removed. The PostgreSQL and Airflow volumes are preserved. Airflow is local/dev with administrative access without authentication. The DAG allows one active run; another run waits. The DAG regenerates the source; do not run it concurrently with the manual flow, as they share data.

## EN — Environment cleanup

`make clean` removes Python/pytest caches while preserving `data/` and Docker volumes. `make down` and `make airflow-down` run the same `docker compose down`: they preserve the PostgreSQL and Airflow volumes, but remove Kafka containers and their messages. `make kafka-down` only stops the brokers and preserves their messages; `make kafka-reset` removes and recreates only the three brokers to provide an empty local topic without touching PostgreSQL or the data lake. Local datasets and databases are not automatically deleted.

To intentionally reset the full demo, use `make reset-demo`. It first validates that every managed path belongs to the repository; it then removes Compose containers and volumes, clears generated `data/` layers while preserving `.gitkeep`, and removes `dbt/target` and `dbt/logs`. It does not remove code, `.env`, `.venv`, documentation, dbt profiles or screenshots.

The reset **does not clear `data/analytics/`**. A Spark summary may predate the reset. Check its `retailpulse.inputs` metadata or rerun the analysis with the new inputs before using it.

## EN — Expected outputs

```text
data/raw/postgres/<table>/load_date=YYYY-MM-DD/<table>.csv
data/bronze/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
data/audit/quality_runs.parquet
data/audit/streaming_quality_runs.parquet
data/silver/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.parquet
data/analytics/purchase_activity/load_date=YYYY-MM-DD/<selection>.parquet
```

Warehouse tables:

```text
warehouse_source.customers
warehouse_source.products
warehouse_source.inventory
warehouse_source.orders
warehouse_source.order_items
warehouse_source.payments
warehouse_source.web_events
```

dbt models:

```text
analytics.dim_customer
analytics.dim_product
analytics.dim_date
analytics.fact_sales
analytics.fact_inventory
analytics.fact_web_events
analytics.fact_web_sessions
```

## EN — Common errors

### Bronze partition does not exist

Likely cause: quality was run before ingestion or with the wrong date.

Fix:

```bash
python -m src.ingest.postgres_to_lake --load-date YYYY-MM-DD
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
```

### Silver partition does not exist

Likely cause: warehouse load was run before quality.

Fix:

```bash
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
```

### dbt cannot find `profiles.yml`

Fix:

```bash
cp dbt/profiles.yml.example dbt/profiles.yml
```

PowerShell:

```powershell
Copy-Item dbt/profiles.yml.example dbt/profiles.yml
```

### Wrong `POSTGRES_HOST`

Outside Docker it is usually:

```text
localhost
```

Inside Airflow/Docker it must be:

```text
postgres
```

### Airflow takes a long time to start

The first startup builds the image and installs dependencies. Check logs:

```bash
make airflow-logs
```

### dbt test fails on relationships

First identify the failing test and inspect its compiled SQL under `dbt/target/compiled/`. Quality checks FK references against parent rows accepted for silver: when a parent is rejected, its children are rejected in cascade too. If the test fails, review rejected records and mart counts before reloading a consistent normal silver partition:

```bash
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

### dbt test fails on accepted_values

A corrupted or demo partition may have been loaded. Load normal silver:

```bash
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```
