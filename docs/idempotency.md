# Idempotency / Idempotencia

## ES — Objetivo

Este documento explica qué datos se reemplazan al reejecutar el batch, qué ocurre al reprocesar un lote de eventos Kafka y en qué casos pueden aparecer duplicados.

La idempotencia aquí es local y limitada. No pretende ser una estrategia productiva completa.

## ES — Principio general

Para una misma entrada y una misma `load_date`, una reejecución debe dejar un resultado equivalente, sin acumular duplicados innecesarios.

La equivalencia se refiere a los datos de negocio con la misma entrada. Los IDs y timestamps técnicos de ingesta/calidad cambian entre ejecuciones y audit acumula registros, por lo que no hay identidad byte a byte ni idempotencia estricta de extremo a extremo.

## ES — Fuente PostgreSQL

`make seed-db` reemplaza el contenido de las tablas fuente en una transacción.

Objetivo:

- evitar duplicados en reejecuciones.
- mantener datos reproducibles usando la misma seed.
- dejar la fuente en un estado conocido.

Limitación:

- en un sistema real, la fuente operacional no se regeneraría dentro del pipeline.

## ES — Raw y bronze

Las rutas dependen de `load_date`:

```text
data/raw/postgres/<table>/load_date=YYYY-MM-DD/<table>.csv
data/bronze/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
```

Para una misma tabla y `load_date`, el archivo se reemplaza.

Todas las tablas de una ejecución se extraen desde una única transacción
PostgreSQL `REPEATABLE READ` de solo lectura. Los cambios concurrentes en la
fuente no mezclan estados distintos dentro del mismo `ingestion_id`.

Objetivo:

- evitar múltiples copias del mismo snapshot lógico.
- permitir reejecución manual.

Limitación:

- la escritura de todas las tablas no es transacción atómica de filesystem.
- no hay versionado histórico por reintento dentro de una misma `load_date`.
- no hay locking entre ejecuciones simultáneas sobre la misma `load_date`.

## ES — Eventos Kafka raw y bronze

Cada consumo escribe un fichero raw nuevo identificado por `run_id`. La conversión mantiene ese identificador:

```text
data/raw/kafka/web_events/event_date=<date>/web_events_<run_id>.jsonl
data/bronze/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/silver/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/rejected/kafka/web_events/event_date=<date>/web_events_<run_id>_rejected.parquet
```

Reprocesar el mismo fichero raw reemplaza su Parquet bronze en la misma ruta, y repetir calidad reemplaza las salidas silver/rejected del mismo `run_id`. No se crean copias adicionales del mismo fichero lógico. Los IDs y timestamps técnicos cambian en cada ejecución, y `streaming_quality_runs.parquet` acumula auditoría. No hay locking entre ejecuciones simultáneas sobre el mismo fichero.

## ES — Silver y rejected

La validación lee una partición bronze y escribe:

```text
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
```

Para la misma `load_date`, las salidas por tabla se reemplazan.

Objetivo:

- mantener una sola versión aprobada y rechazada por partición.
- evitar duplicados por reejecución.

Limitación:

- los archivos silver/rejected no conservan versiones anteriores de la misma partición.

## ES — Audit

`data/audit/quality_runs.parquet` acumula una fila por tabla y ejecución de calidad.

Esto no es estrictamente idempotente, porque una reejecución añade nuevas filas de auditoría. Es intencional: la auditoría debe conservar evidencia de cada ejecución.

Objetivo:

- preservar historial de validaciones.
- comparar conteos entre ejecuciones.
- ver si una reejecución cambió resultados.

Limitación:

- no hay control de concurrencia sobre el archivo local de audit.

## ES — Warehouse

La carga a `warehouse_source` usa full refresh / replace.

Objetivo:

- evitar duplicados en tablas warehouse.
- hacer que el estado final dependa de la última carga silver.
- simplificar la v1.0.

Limitación:

- no conserva histórico de snapshots.
- no demuestra incrementalidad.

Los eventos streaming sí usan append incremental. Antes de cargar un `run_id`, el loader exige la última auditoría aprobada y verifica que silver pertenece a la ingesta bronze actual. `warehouse_source.web_events.event_id` es clave primaria; `ON CONFLICT DO NOTHING` hace que repetir el mismo evento no cambie el recuento. Un `event_id` ya existente se considera replay y no actualiza su payload.

El reproceso reutiliza el fichero y el `run_id` existentes; no vuelve a publicar el lote. Un lote nuevo usa una `EVENT_SEED` no utilizada. Reutilizar la misma seed con otro `EVENT_COUNT` no forma parte del contrato reproducible porque puede generar un mismo `event_id` con contenido distinto.

Esta idempotencia presupone el mismo dataset sintético. No cubre regenerar clientes o productos con otra seed o volumen mientras se conserva `web_events`: en ese caso, los IDs históricos podrían desaparecer o representar otras entidades y debe iniciarse una demo limpia.

La demo limpia se inicia explícitamente con `make reset-demo`; `seed-db` no elimina el histórico streaming de forma implícita.

## ES — Análisis local con PySpark

La ruta del resumen depende de la fecha batch y del conjunto de lotes de eventos, sin importar su orden. Repetir la misma selección reemplaza el Parquet solo si la ejecución termina correctamente. Los metadatos `retailpulse.inputs` permiten comprobar qué archivos se utilizaron.

Por ejemplo, analizar el lote A y después A+B genera **dos resúmenes**. No deben sumarse: ambos incluyen A. Para obtener el total de los dos lotes, se utiliza el resultado de A+B.

## ES — dbt

dbt reconstruye staging y marts desde `warehouse_source`.

Objetivo:

- que los marts reflejen el estado actual del warehouse.
- permitir reejecutar `dbt run` y `dbt test`.

Limitación:

- no se usan modelos incrementales en v1.0.

## ES — Airflow

El DAG coordina los mismos comandos manuales y comparte `load_date` entre ingesta, calidad y warehouse.

Objetivo:

- evitar mezclar particiones de distintas fechas.
- mantener trazabilidad por task.

Limitación:

- Airflow limita el DAG a una ejecución activa y reintenta cada tarea una vez
  tras dos minutos, pero no implementa locks externos por partición,
  SLA/alertas ni una estrategia productiva de reintentos y recuperación.

## ES — Reglas prácticas

- Usar la misma `load_date` desde ingesta hasta warehouse.
- No cargar warehouse desde particiones demo salvo para pruebas controladas.
- Ejecutar `dbt run` después de `load-warehouse`.
- Para eventos, conservar `event_date` y `run_id` desde bronze hasta `load-events-warehouse`.
- Revisar audit si se repite una validación.
- No interpretar audit acumulado como tabla deduplicada de estado final.

---

## EN — Objective

This document explains which data is replaced when the batch pipeline runs again, what happens when a Kafka event batch is reprocessed and when duplicates can occur.

Idempotency here is local and limited. It is not a full production strategy.

## EN — General principle

For the same input and the same `load_date`, a rerun should leave an equivalent result without accumulating unnecessary duplicates.

Equivalence refers to business data for the same input. Ingestion/quality IDs and timestamps change between runs and audit accumulates records, so there is no byte-for-byte identity or strict end-to-end idempotency.

## EN — PostgreSQL source

`make seed-db` replaces the contents of source tables in a transaction.

Goal:

- avoid duplicates on reruns.
- keep data reproducible with the same seed.
- leave the source in a known state.

Limitation:

- in a real system, the operational source would not be regenerated inside the pipeline.

## EN — Raw and bronze

Paths depend on `load_date`:

```text
data/raw/postgres/<table>/load_date=YYYY-MM-DD/<table>.csv
data/bronze/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
```

For the same table and `load_date`, the file is replaced.

All tables in one run are extracted through a single read-only PostgreSQL
`REPEATABLE READ` transaction. Concurrent source changes cannot mix different
states under the same `ingestion_id`.

Goal:

- avoid multiple copies of the same logical snapshot.
- allow manual reruns.

Limitation:

- writing all tables is not an atomic filesystem transaction.
- there is no historical versioning by retry inside the same `load_date`.
- there is no locking between simultaneous runs for the same `load_date`.

## EN — Kafka raw and bronze events

Each consumer run writes a new raw file identified by `run_id`. Conversion keeps that identifier:

```text
data/raw/kafka/web_events/event_date=<date>/web_events_<run_id>.jsonl
data/bronze/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/silver/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/rejected/kafka/web_events/event_date=<date>/web_events_<run_id>_rejected.parquet
```

Reprocessing the same raw file replaces its bronze Parquet at the same path, and repeating quality replaces silver/rejected outputs for the same `run_id`. No extra copies of the same logical file are created. Technical IDs and timestamps change on every run, while `streaming_quality_runs.parquet` accumulates audit history. There is no locking between concurrent runs on the same file.

## EN — Silver and rejected

Validation reads a bronze partition and writes:

```text
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
```

For the same `load_date`, table outputs are replaced.

Goal:

- keep one approved and rejected version per partition.
- avoid duplicates caused by reruns.

Limitation:

- silver/rejected files do not keep previous versions of the same partition.

## EN — Audit

`data/audit/quality_runs.parquet` appends one row per table and quality execution.

This is not strictly idempotent because a rerun adds new audit rows. That is intentional: audit should preserve evidence of every execution.

Goal:

- preserve validation history.
- compare row counts between runs.
- see whether a rerun changed results.

Limitation:

- no concurrency control over the local audit file.

## EN — Warehouse

Loading into `warehouse_source` uses full refresh / replace.

Goal:

- avoid duplicates in warehouse tables.
- make final state depend on the latest silver load.
- simplify v1.0.

Limitation:

- no snapshot history.
- no incremental loading.

Streaming events do use incremental append. Before loading a `run_id`, the loader requires the latest approved audit record and verifies that silver belongs to the current bronze ingestion. `warehouse_source.web_events.event_id` is the primary key; `ON CONFLICT DO NOTHING` means replaying the same event does not change row counts. An existing `event_id` is treated as a replay and does not update its payload.

Reprocessing reuses the existing file and `run_id`; it does not publish the batch again. A new batch uses an unused `EVENT_SEED`. Reusing the same seed with another `EVENT_COUNT` is outside the reproducibility contract because it can generate the same `event_id` with different content.

This idempotency assumes the same synthetic dataset. It does not cover regenerating customers or products with another seed or volume while preserving `web_events`: historical IDs could disappear or represent different entities, so a clean demo is required.

Start that clean demo explicitly with `make reset-demo`; `seed-db` does not implicitly delete streaming history.

## EN — Local PySpark analysis

The summary path depends on the batch date and the selected event runs, regardless of their order. Repeating the selection replaces the Parquet file only on success. Its `retailpulse.inputs` metadata identifies the files used.

For example, analyzing A and then A+B produces **two summaries**. Do not add them together: both include A. Use the A+B result for the combined count.

## EN — dbt

dbt rebuilds staging and marts from `warehouse_source`.

Goal:

- keep marts aligned with the current warehouse state.
- allow rerunning `dbt run` and `dbt test`.

Limitation:

- no incremental dbt models in v1.0.

## EN — Airflow

The DAG coordinates the same manual commands and shares `load_date` across ingestion, quality and warehouse.

Goal:

- avoid mixing partitions from different dates.
- keep task-level traceability.

Limitation:

- Airflow limits the DAG to one active run and retries each task once after two
  minutes, but it does not implement external partition locks, SLAs/alerts, or
  a production retry and recovery strategy.

## EN — Practical rules

- Use the same `load_date` from ingestion to warehouse.
- Do not load warehouse from demo partitions except for controlled tests.
- Run `dbt run` after `load-warehouse`.
- For events, keep the same `event_date` and `run_id` from bronze through `load-events-warehouse`.
- Review audit if validation is repeated.
- Do not interpret appended audit as a deduplicated final-state table.
