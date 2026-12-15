# Idempotency / Idempotencia

## ES — ¿Qué ocurre si ejecuto un paso dos veces?

Si cargas 20 eventos nuevos en el warehouse y repites la carga del mismo lote, la segunda ejecución inserta **0 filas**. Si además vuelves a producir los mensajes, Kafka sí guarda otras 20 entregas. La diferencia está en qué se repite y qué identifica cada registro.

En RetailPulse, *idempotencia* significa obtener el mismo resultado de negocio al procesar las mismas entradas. No significa que los archivos sean idénticos: cambian los identificadores y las horas de ejecución, y cada validación deja una nueva entrada en auditoría.

## ES — Repetir el batch

| Paso | Qué se conserva al repetirlo |
|---|---|
| `make seed-db` | Reemplaza los datos de las seis tablas dentro de una transacción. La misma configuración reproduce la tienda simulada. |
| `make ingest-lake` | Con la misma `load_date`, reemplaza el CSV y el Parquet de cada tabla. El nuevo intento tiene otro `ingestion_id`. |
| `make quality` | Una validación correcta reemplaza silver y rejected para esa fecha. `data/audit/quality_runs.parquet` conserva el historial por tabla. |
| `make load-warehouse` | Reemplaza las filas de las seis tablas en una única transacción. Si falla, PostgreSQL revierte los cambios. No toca `web_events`. |
| `make dbt-run` y `make dbt-test` | Reconstruyen los modelos y comprueban el resultado. Hasta entonces, los marts pueden mostrar la carga anterior. |

```text
data/raw/postgres/<table>/load_date=YYYY-MM-DD/<table>.csv
data/bronze/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
```

**Ejemplo de interrupción.** Si una nueva ingesta se detiene después de escribir dos tablas, esas dos pueden tener un `ingestion_id` distinto de las otras cuatro. `REPEATABLE READ` garantiza una lectura coherente de PostgreSQL, pero no convierte las seis escrituras en una operación indivisible. Calidad detecta la mezcla y bloquea silver.

Repite la ingesta completa, calidad y la carga con la misma `load_date`. Aunque veas archivos silver anteriores, el [cargador](../src/warehouse/load_silver_to_warehouse.py) comprueba la última auditoría y la procedencia de los archivos. No uses una partición de demostración para recuperar el warehouse.

## ES — Reprocesar eventos o producir un lote nuevo

Cada consumo tiene un `run_id`. Dentro de cada `event_date`, ese identificador se conserva en las rutas:

```text
data/raw/kafka/web_events/event_date=<date>/web_events_<run_id>.jsonl
data/bronze/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/silver/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/rejected/kafka/web_events/event_date=<date>/web_events_<run_id>_rejected.parquet
```

- **Reprocesar:** usa el `EVENT_DATE` y `EVENT_RUN_ID` originales en `make bronze-events`, `make quality-events` y `make load-events-warehouse`. Las dos primeras operaciones reemplazan archivos en las mismas rutas. `streaming_quality_runs.parquet` registra cada validación.
- **Añadir eventos:** utiliza una `EVENT_SEED` nueva. Cambiar solo `EVENT_COUNT` puede reutilizar un `event_id` con contenido distinto. Si regeneras clientes o productos con otra semilla o volumen, comienza una demo limpia: `seed-db` no borra el historial web. Revisa antes el alcance de `make reset-demo` en el [runbook](runbook.md).

### El mismo evento en dos lotes

[Kafka](streaming.md) permite entregas repetidas. Por ejemplo, si el consumidor guarda raw y falla antes de confirmar el offset, puede volver a recibir el mensaje. Cada paso responde a una pregunta distinta:

| Paso | Qué ocurre con un `event_id` repetido |
|---|---|
| Calidad | Si valida ambas copias juntas, rechaza las dos. Sin `EVENT_RUN_ID` se procesan todos los archivos de la fecha y puede cambiar un silver anterior. |
| Warehouse | Solo carga silver aprobado y vigente. `ON CONFLICT DO NOTHING` conserva el primer evento insertado, incluso si el contenido nuevo es diferente. |
| Spark | Al combinar lotes aprobados, cuenta una sola vez las copias idénticas. Si cambia el contenido de negocio del mismo ID, no publica el resumen. |

## ES — Análisis local con PySpark

La ruta del resumen depende de la fecha batch y del conjunto de lotes de eventos, sin importar su orden. Repetir la misma selección reemplaza el Parquet solo si la ejecución termina correctamente. Los metadatos `retailpulse.inputs` permiten comprobar qué archivos se utilizaron.

Por ejemplo, analizar el lote A y después A+B genera **dos resúmenes**. No deben sumarse: ambos incluyen A. Para obtener el total de los dos lotes, se utiliza el resultado de A+B.

## ES — Ejecuciones simultáneas

El [DAG](orchestration.md) comparte la fecha entre las tareas y admite una ejecución activa. Esto no bloquea los comandos manuales. Evita escribir a la vez en la misma partición o en la auditoría local: no hay bloqueo entre procesos ni versiones por intento.

---

## EN — What if I run a step twice?

Load 20 new events into the warehouse and repeat the same load: the second run inserts **0 rows**. Produce the messages again and Kafka stores another 20 deliveries. The outcome depends on which step you repeat and how it identifies records.

In RetailPulse, *idempotency* means processing the same inputs produces the same business result. The files need not be identical: run IDs and timestamps change, and each validation adds an audit entry.

## EN — Repeating the batch

| Step | What happens on a rerun |
|---|---|
| `make seed-db` | Replaces the data in all six tables in one transaction. The same configuration reproduces the simulated store. |
| `make ingest-lake` | For the same `load_date`, replaces each table's CSV and Parquet files. The attempt gets a new `ingestion_id`. |
| `make quality` | Successful validation replaces silver and rejected for that date. `data/audit/quality_runs.parquet` keeps the history by table. |
| `make load-warehouse` | Replaces rows in all six tables in one transaction. PostgreSQL rolls back on failure. It leaves `web_events` untouched. |
| `make dbt-run` and `make dbt-test` | Rebuild and check the models. Until then, marts may show the previous load. |

```text
data/raw/postgres/<table>/load_date=YYYY-MM-DD/<table>.csv
data/bronze/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
```

**Interrupted ingestion.** If a new extraction stops after writing two tables, they may have a different `ingestion_id` from the other four. `REPEATABLE READ` guarantees a consistent PostgreSQL read, but does not make the six file writes atomic. Quality detects the mismatch and blocks silver publication.

Repeat the full extraction, validation and load with the same `load_date`. Old silver files may still be visible, but the [loader](../src/warehouse/load_silver_to_warehouse.py) checks the latest audit and file provenance. Do not recover the warehouse from a demo partition.

## EN — Reprocessing events or producing a new batch

Each consumer run has a `run_id`. Within each `event_date`, the paths preserve that ID:

```text
data/raw/kafka/web_events/event_date=<date>/web_events_<run_id>.jsonl
data/bronze/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/silver/kafka/web_events/event_date=<date>/web_events_<run_id>.parquet
data/rejected/kafka/web_events/event_date=<date>/web_events_<run_id>_rejected.parquet
```

- **Reprocess:** pass the original `EVENT_DATE` and `EVENT_RUN_ID` to `make bronze-events`, `make quality-events` and `make load-events-warehouse`. The first two operations replace files at the same paths. `streaming_quality_runs.parquet` records each validation.
- **Add events:** choose a new `EVENT_SEED`. Changing only `EVENT_COUNT` can reuse an `event_id` with different content. If you regenerate customers or products with a different seed or volume, start a clean demo: `seed-db` does not clear web history. Review what `make reset-demo` removes in the [runbook](runbook.md) first.

### The same event in two runs

[Kafka](streaming.md) allows redelivery. For example, if the consumer writes raw and fails before committing the offset, it may receive the message again. Each stage answers a different question:

| Stage | What happens to a repeated `event_id` |
|---|---|
| Quality | Validating both copies together rejects both. Without `EVENT_RUN_ID`, all files for the date are processed, potentially changing earlier silver results. |
| Warehouse | Only current, approved silver is loaded. `ON CONFLICT DO NOTHING` keeps the first event inserted, even if the new payload differs. |
| Spark | When combining approved runs, identical copies count once. Conflicting business data for an ID stops publication. |

## EN — Local PySpark analysis

The summary path depends on the batch date and the selected event runs, regardless of their order. Repeating the selection replaces the Parquet file only on success. Its `retailpulse.inputs` metadata identifies the files used.

For example, analyzing A and then A+B produces **two summaries**. Do not add them together: both include A. Use the A+B result for the combined count.

## EN — Concurrent runs

The [DAG](orchestration.md) shares the date across tasks and allows one active run. This does not block manual commands. Avoid concurrent writes to the same partition or local audit file: there is no cross-process locking or per-attempt versioning.
