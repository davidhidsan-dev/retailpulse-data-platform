# Runbook / Guía de ejecución

## ES — Por dónde empezar

- **Primera ejecución:** prepara el entorno, inicia PostgreSQL y completa el batch. Añade Kafka después si necesitas eventos.
- **Ya tienes archivos raw de Kafka:** empieza en `bronze-events` con su fecha e identificador. No vuelvas a producirlos.
- **Ya tienes ambos flujos validados:** ve al análisis con PySpark. Conserva bronze, silver y las auditorías.
- **Quieres probar Airflow:** usa el DAG en lugar del batch manual. Ambos regeneran la fuente y escriben en las mismas rutas.

Requisitos: Git, Python 3.11, Make, Docker Desktop o Docker Engine con Compose v2. Java 17 solo es necesario para PySpark.

## ES — Preparación inicial

Desde la raíz del proyecto, elige el bloque de tu terminal.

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

**Antes de ejecutar:** comprueba que `.env` apunta a una base de demostración. `make seed-db` vacía las tablas fuente con `TRUNCATE ... CASCADE` y puede afectar a otras tablas que dependan de ellas. No lo ejecutes sobre una base compartida.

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

**Comprobación:** tras `dbt-test`, ejecuta esta consulta en PostgreSQL. Sustituye `analytics` si has cambiado `DBT_SCHEMA`. Con los valores por defecto y sin rechazos, espera 10.000 pedidos y al menos 10.000 líneas.

```sql
SELECT COUNT(*) AS order_lines, COUNT(DISTINCT order_id) AS orders
FROM analytics.fact_sales;
```

## ES — Flujo streaming hasta dbt

Para crear el primer lote, deja PostgreSQL activo tras el batch. Verifica las variables `KAFKA_*` de `.env` y usa un topic vacío. Ejecuta `make kafka-up` y espera a que `make kafka-ps` muestre tres brokers `healthy`.

```bash
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20
```

Si se han guardado 20 eventos en raw, el consumidor muestra `raw=20; dlq=0`. En el siguiente bloque sustituye `YYYY-MM-DD` por la fecha de `event_date` (por defecto, `2026-01-01`) y `<run_id>` por el identificador de `web_events_<run_id>.jsonl`, sin los signos `< >`. Para otro lote usa una semilla nueva. [Demos y diagnóstico de Kafka](streaming.md).

```bash
make bronze-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
```

La carga exige audit aprobado y silver coherente con bronze. Repetir `load-events-warehouse` no duplica `event_id`; informa las filas ya existentes como duplicados omitidos. No cargues el `run_id=quality-demo` como dataset normal.

## ES — Análisis con PySpark local (opcional)

Para publicar el resumen con historial, sigue la [guía de Delta Lake](delta_lake.md). Indica todos los lotes que quieres conservar en el informe de esa fecha batch. `make reset-demo` no borra Gold.

Para usar Docker sin instalar Java en el equipo, levanta el clúster con `make spark-up`. Usa `make spark-test` para ejecutar las pruebas con datos temporales o sigue la ruta A de [Spark Standalone](spark_standalone.md) para analizar tus datos de silver. Es un proyecto Compose independiente: `make down` y `make reset-demo` no lo detienen. Termina las consultas antes de reiniciar la tienda y usa `make spark-down` para parar el clúster.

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

Las pruebas base no requieren servicios. Las integraciones son opcionales: `RUN_POSTGRES_INTEGRATION=1` solo con una **base desechable** y `RUN_KAFKA_INTEGRATION=1` con los tres brokers activos. Las [pruebas de Spark](spark_local.md) usan su entorno independiente.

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
- las filas inválidas aparecen en `rejected`.
- `rejection_reason` explica el motivo.
- la auditoría muestra `warning` para las tablas con rechazos.

La fecha de origen debe contener las seis tablas bronze. La demo usa `2099-01-01` por defecto y no debe cargarse como dataset analítico normal.

Para probar eventos, ejecuta `make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=<source_run_id>` con un bronze de al menos cinco filas. Comprueba los rechazos bajo `data/demo/`, no en la partición normal.

## ES — Airflow local

Solo para uso local: acceso administrativo sin autenticación. El DAG regenera la fuente y admite una ejecución activa. No lo combines con una ejecución manual. Usa `Ctrl+C` para salir de los logs.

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

**Atención:** `make airflow-down` también elimina los brokers Kafka y sus mensajes.

## ES — Limpieza del entorno

| Comando | Efecto |
|---|---|
| `make clean` | Limpia cachés Python y pytest. Conserva los datos y volúmenes. |
| `make kafka-down` | Detiene solo los brokers. Sus contenedores conservan los mensajes. |
| `make kafka-reset` | Elimina mensajes y offsets y recrea los tres brokers. Conserva PostgreSQL y el lake. |
| `make down` o `make airflow-down` | Elimina todos los contenedores, incluidos los de Kafka. Conserva los volúmenes de PostgreSQL y Airflow. |
| `make reset-demo` | Tras comprobar las rutas, elimina los contenedores **y volúmenes**, vacía `raw`, `bronze`, `silver`, `rejected`, `audit` y `demo` bajo `data/` y limpia `dbt/target` y `dbt/logs`. |

Reserva `reset-demo` para empezar otra simulación, por ejemplo si cambias la semilla o el número de clientes o productos. Conserva `.gitkeep`, código, configuración, entornos, documentación y capturas.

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

### Falla una prueba de relaciones (`relationships`) de dbt

Localiza el test en la salida de dbt y consulta su SQL en `dbt/target/compiled/`. Identifica la clave que falta y la tabla donde debería existir.

- **Eventos web:** comprueba si el historial de eventos y las dimensiones pertenecen a la misma tienda. Recargar el batch no borra el historial ni corrige un evento ya almacenado.
- **Batch:** revisa los rechazos y los recuentos de los marts. Calidad comprueba las claves foráneas contra las filas aceptadas. Si se rechaza una fila padre, sus hijas tampoco deberían aparecer en silver.

Si el problema era haber cargado una fecha equivocada, vuelve a cargar la partición batch correcta y reconstruye los modelos:

```bash
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

### Falla una prueba de valores permitidos (`accepted_values`) de dbt

Compara el valor que falló con los admitidos en [schema.yml](../dbt/models/marts/schema.yml). Si cargaste una partición batch de demostración por error, valida y carga la fecha correcta:

```bash
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

---

## EN — Where to start

- **First run:** set up the environment, start PostgreSQL and complete the batch. Add Kafka afterwards if you need events.
- **Already have Kafka raw files?** Start at `bronze-events` with the file's date and run ID. Do not produce the events again.
- **Both inputs validated?** Go to local PySpark analysis. Keep bronze, silver and audit files.
- **Trying Airflow?** Run the DAG instead of the manual batch. Both regenerate the source and write to the same paths.

Requirements: Git, Python 3.11, Make, Docker Desktop or Docker Engine with Compose v2. Only PySpark needs Java 17.

## EN — Initial setup

From the project root, choose the block for your shell.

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

**Before running:** check that `.env` points to a demo database. `make seed-db` clears source tables with `TRUNCATE ... CASCADE` and can affect other tables that depend on them. Do not run it against a shared database.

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

**Check:** after `dbt-test`, run this query in PostgreSQL. Replace `analytics` if you changed `DBT_SCHEMA`. With default settings and no rejects, expect 10,000 orders and at least 10,000 lines.

```sql
SELECT COUNT(*) AS order_lines, COUNT(DISTINCT order_id) AS orders
FROM analytics.fact_sales;
```

## EN — Streaming flow through dbt

For a first batch, leave PostgreSQL running. Check `KAFKA_*` in `.env` and use an empty topic. Run `make kafka-up` and wait for `make kafka-ps` to show three healthy brokers.

```bash
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20
```

If all 20 events reached raw, the consumer reports `raw=20; dlq=0`. Replace `YYYY-MM-DD` below with the `event_date` directory date (default `2026-01-01`), and replace `<run_id>` with the ID from `web_events_<run_id>.jsonl`, without angle brackets. Use a fresh seed for a new batch. [Kafka demos and troubleshooting](streaming.md).

```bash
make bronze-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=YYYY-MM-DD EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
```

Loading requires approved audit and silver consistent with bronze. Repeating `load-events-warehouse` does not duplicate `event_id`; it reports existing rows as skipped duplicates. Do not load `run_id=quality-demo` as a normal dataset.

## EN — Local PySpark analysis (optional)

To publish a versioned summary, follow the [Delta Lake guide](delta_lake.md). Include every run you want in the report for that batch date. `make reset-demo` does not delete Gold.

To use Docker without installing Java on the host, start the cluster with `make spark-up`. Use `make spark-test` to run tests on temporary data or follow path A in [Spark Standalone](spark_standalone.md) to analyze your silver data. This is a separate Compose project: `make down` and `make reset-demo` do not stop it. Finish queries before resetting the store and use `make spark-down` to stop the cluster.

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

Base tests run without services. Integrations are opt-in: set `RUN_POSTGRES_INTEGRATION=1` only for a **disposable database** and `RUN_KAFKA_INTEGRATION=1` with all three brokers running. [Spark tests](spark_local.md) use their own environment.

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
- the audit shows `warning` for tables with rejected rows.

The source date must contain all six bronze tables. The demo defaults to `2099-01-01` and must not be loaded as the normal analytical dataset.

For events, run `make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=<source_run_id>` using a bronze file with at least five rows. Check rejects under `data/demo/`, not the regular partition.

## EN — Local Airflow

Local use only: administrative access without authentication. The DAG regenerates the source and allows one active run. Do not run it alongside the manual pipeline. Use `Ctrl+C` to exit logs.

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

**Warning:** `make airflow-down` also removes Kafka brokers and their messages.

## EN — Environment cleanup

| Command | Effect |
|---|---|
| `make clean` | Clears Python and pytest caches. Keeps data and volumes. |
| `make kafka-down` | Stops only the brokers. Their containers retain messages. |
| `make kafka-reset` | Removes messages and offsets and recreates the three brokers. Keeps PostgreSQL and the lake. |
| `make down` or `make airflow-down` | Removes all containers, including Kafka. Keeps PostgreSQL and Airflow volumes. |
| `make reset-demo` | After checking paths, removes containers **and volumes**, clears `raw`, `bronze`, `silver`, `rejected`, `audit` and `demo` under `data/`, plus `dbt/target` and `dbt/logs`. |

Reserve `reset-demo` for starting a different simulation, for example after changing the seed or customer or product counts. It preserves `.gitkeep`, code, configuration, environments, documentation and screenshots.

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

### A dbt relationships test fails

Find the failing test in the dbt output and inspect its SQL in `dbt/target/compiled/`. Identify the missing key and the table that should contain it.

- **Web events:** check whether the event history and dimensions belong to the same simulated store. Reloading the batch does not clear history or correct a stored event.
- **Batch:** review rejected rows and mart counts. Quality checks foreign keys against accepted rows. If a parent is rejected, its children should not appear in silver either.

If you loaded the wrong date, reload the correct batch partition and rebuild the models:

```bash
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```

### dbt test fails on accepted_values

Compare the failing value with the allowed values in [schema.yml](../dbt/models/marts/schema.yml). If you loaded a demo batch partition by mistake, validate and load the correct date:

```bash
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
make load-warehouse LOAD_DATE=YYYY-MM-DD
make dbt-run
make dbt-test
```
