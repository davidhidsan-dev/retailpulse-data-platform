# Orchestration / Orquestación

## ES — ¿Hasta dónde llegó el batch?

Si falla la validación, ¿se ha llegado a cargar el warehouse? En el [DAG de RetailPulse](../dags/retailpulse_batch_pipeline.py) cada tarea espera a que termine correctamente la anterior. Airflow muestra el estado, la duración y los logs de cada paso. Si `validate_bronze_quality` falla, se reintenta una vez tras dos minutos. Si vuelve a fallar, no se ejecutan la carga ni dbt.

El DAG `retailpulse_batch_pipeline` llama a los mismos comandos Python y dbt del flujo manual. No incluye las reglas de negocio. La producción y el consumo de eventos Kafka y el análisis con Spark se ejecutan por separado.

## ES — Las siete tareas, en orden

| Task | Responsabilidad |
|---|---|
| `init_source_schema` | Crea el esquema fuente operacional. |
| `seed_source_data` | Genera y carga datos sintéticos. |
| `ingest_postgres_to_lake` | Extrae PostgreSQL hacia raw y bronze. |
| `validate_bronze_quality` | Valida bronze y escribe silver, rejected y audit. |
| `load_silver_to_warehouse` | Carga silver en `warehouse_source`. |
| `dbt_run` | Construye staging y marts. |
| `dbt_test` | Ejecuta tests dbt. |

## ES — Fecha de carga

La ingesta, la validación y la carga comparten `load_date`. Así, si la primera tarea empieza antes de medianoche y la última termina al día siguiente, las tres siguen usando la misma partición.

Puede pasarse al lanzar el DAG:

```json
{
  "load_date": "2026-01-01"
}
```

Si no se indica, se usa la fecha lógica del DAG; si el run manual no tiene fecha lógica, se utiliza `dag_run.run_after` en UTC.

## ES — Ejecución local

```bash
make airflow-up
make airflow-ps
make airflow-logs
```

Abrir:

```text
http://localhost:8080
```

El DAG nace pausado: actívalo y pulsa **Trigger DAG** con una fecha válida. Esta configuración local concede acceso administrativo sin autenticación. El DAG regenera la fuente sintética y comparte archivos y tablas con el flujo manual; no ejecutes ambos a la vez.

Detener:

```bash
make airflow-down
```

**Este comando elimina todos los contenedores del proyecto**, incluidos los de Kafka y sus mensajes. Los volúmenes de PostgreSQL y Airflow se conservan.

## ES — Qué se ejecuta dentro de Docker

`make up` inicia solo PostgreSQL. `make airflow-up` también construye e inicia Airflow. Los dos comandos usan el mismo [Compose](../docker-compose.yml). El contenedor ve el repositorio montado en `/opt/airflow/retailpulse`: los archivos que genera aparecen también en tu equipo.

La [imagen](../Dockerfile.airflow) separa las dependencias de Airflow de las del pipeline. Prescinde de los proveedores de Google y Snowflake, que el DAG no usa. Solo fijamos versiones en `requirements-airflow-base.txt` cuando la imagen oficial aún no incluye una corrección de seguridad. Las tareas usan el entorno de `requirements-airflow.txt`. [CI](../.github/workflows/ci.yml) audita los paquetes instalados de Airflow y, por separado, las dependencias declaradas en `requirements.txt`.

## ES — Ejecución sin Airflow

El flujo manual sigue disponible:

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

## ES — Límites de la ejecución local

El DAG es manual y lineal. No recupera automáticamente fechas anteriores y admite una sola ejecución activa. Esta restricción no impide que alguien lance el batch desde la terminal. La regeneración de la fuente forma parte de la demo; en una tienda real la aplicación crearía los pedidos. No se configuran alertas externas, plazos de servicio (SLA) ni gestión de secretos de producción.

---

## EN — How far did the batch get?

If validation fails, has the warehouse already been loaded? In the [RetailPulse DAG](../dags/retailpulse_batch_pipeline.py), each task waits for the previous one to succeed. Airflow shows the status, duration and logs of each step. If `validate_bronze_quality` fails, it retries once after two minutes. If it fails again, neither the load nor dbt runs.

The `retailpulse_batch_pipeline` DAG calls the same Python and dbt commands as the manual workflow. Business rules stay outside the DAG. Kafka production and consumption and Spark analysis run separately.

## EN — The seven tasks in order

| Task | Responsibility |
|---|---|
| `init_source_schema` | Creates the operational source schema. |
| `seed_source_data` | Generates and loads synthetic data. |
| `ingest_postgres_to_lake` | Extracts PostgreSQL into raw and bronze. |
| `validate_bronze_quality` | Validates bronze and writes silver, rejected and audit. |
| `load_silver_to_warehouse` | Loads silver into `warehouse_source`. |
| `dbt_run` | Builds staging and marts. |
| `dbt_test` | Runs dbt tests. |

## EN — Load date

Ingestion, validation and loading share `load_date`. Even if the run crosses midnight, all three use the same partition. You can set the date when triggering the DAG:

```json
{
  "load_date": "2026-01-01"
}
```

If omitted, the DAG logical date is used; when a manual run has no logical date, `dag_run.run_after` in UTC is used instead.

## EN — Local execution

```bash
make airflow-up
make airflow-ps
make airflow-logs
```

Open:

```text
http://localhost:8080
```

The DAG starts paused: enable it and select **Trigger DAG** with a valid date. This local configuration grants administrative access without authentication. The DAG regenerates the synthetic source and shares files and tables with the manual flow; do not run both at the same time.

Stop:

```bash
make airflow-down
```

**This removes all project containers**, including Kafka brokers and their messages. PostgreSQL and Airflow volumes are preserved.

## EN — What runs inside Docker

`make up` starts PostgreSQL alone. `make airflow-up` also builds and starts Airflow. Both use the same [Compose file](../docker-compose.yml). The container mounts the repository at `/opt/airflow/retailpulse`, so generated files also appear on your machine.

The [image](../Dockerfile.airflow) separates Airflow dependencies from pipeline dependencies. It removes the unused Google and Snowflake providers. We only pin versions in `requirements-airflow-base.txt` when the official image does not yet include a security fix. Tasks use the environment installed from `requirements-airflow.txt`. [CI](../.github/workflows/ci.yml) audits installed Airflow packages and, separately, dependencies declared in `requirements.txt`.

## EN — Execution without Airflow

The manual flow remains available:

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

## EN — Limits of local execution

The DAG is manual and linear. It does not automatically catch up on past dates and allows one active run. This does not prevent someone from running the batch in a terminal. Regenerating the source is part of the demo; in a real store, the application would create the orders. External alerts, service-level agreements (SLAs) and production secret management are not configured.
