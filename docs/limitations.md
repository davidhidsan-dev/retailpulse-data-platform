# Limitations / Limitaciones

## ES — Objetivo

Este documento resume las limitaciones conocidas del pipeline batch v1.0, la vertical streaming v2.0 y el análisis local con PySpark v2.1 para evitar vender el proyecto como algo que todavía no es.

## ES — Datos sintéticos

Los datos son sintéticos y generados con reglas controladas.

Implicaciones:

- no representan una empresa real.
- no sirven para conclusiones comerciales reales.
- sí sirven para demostrar diseño de pipeline, calidad, modelado y orquestación.

## ES — Pipeline local

El pipeline batch y la vertical streaming se ejecutan en local. El consumer Kafka procesa lotes finitos, no un servicio continuo.

No incluye:

- despliegue cloud.
- alta disponibilidad.
- escalado distribuido.
- gestión productiva de secretos.
- monitorización externa.

## ES — Data lake local

Las capas `raw`, `bronze`, `silver`, `rejected` y `audit` viven en filesystem local.

Limitaciones:

- sin catálogo de datos.
- sin control de permisos por capa.
- sin versionado de objetos.
- sin almacenamiento tipo S3/MinIO en el alcance actual.
- sin control robusto de concurrencia.

## ES — Ingesta full snapshot

La ingesta extrae tablas completas.

Limitaciones:

- no hay CDC.
- no hay incrementalidad.
- no hay watermark.
- reejecutar una misma `load_date` reemplaza outputs.

## ES — Calidad de datos

Las reglas son deterministas y locales.

Limitaciones:

- no hay reglas estadísticas.
- no hay detección avanzada de anomalías.
- no hay SLA de frescura.
- no hay circuito automático de corrección de rejected.
- audit es archivo local, no observabilidad productiva.

## ES — Warehouse

Las tablas batch de `warehouse_source` usan full refresh / replace. `web_events` usa append con deduplicación por `event_id`.

Limitaciones:

- no conserva histórico de snapshots.
- no hay merge incremental para las tablas batch.
- un `event_id` repetido se ignora; no existe actualización de eventos ya almacenados.
- el histórico `web_events` presupone la misma generación sintética que `customers` y `products`; cambiar su seed o volumen requiere una demo limpia.
- no hay SCD.
- no hay particionado físico de warehouse.

## ES — dbt

El modelo dbt es inicial.

Limitaciones:

- marts pequeños.
- sin capa semántica de métricas.
- sin métricas avanzadas.
- sin modelos incrementales.
- sin snapshots dbt.
- tests básicos, aunque útiles.

## ES — Airflow

Airflow es local/dev.

Limitaciones:

- modo standalone.
- sin Celery/Kubernetes.
- sin alertas externas.
- sin SLA.
- sin backfills avanzados.
- sin gestión productiva de usuarios y permisos.

## ES — PySpark local

- `local[2]` ejecuta hasta dos tareas en un equipo, no en un clúster.
- El resumen debe caber en memoria. La comparación con pandas también carga las entradas en memoria.
- `no_prior_purchase` indica que no consta un pago anterior en la carga seleccionada, no que el cliente nunca haya comprado el producto.
- Spark detecta referencias ausentes, pero no puede distinguir clientes o productos de distintas simulaciones que reutilizan el mismo ID.

## ES — Herramientas fuera del alcance actual

No forman parte del alcance actual:

- dashboard.
- MongoDB.
- ML.
- GenAI.
- HDFS.
- MinIO.

Estas tecnologías solo deberían añadirse después si resuelven un problema concreto y documentado.

## ES — Riesgo principal

El mayor riesgo del proyecto no es que falten herramientas, sino añadir demasiadas antes de cerrar bien el flujo actual.

La prioridad es que ambos flujos sean claros, reproducibles y explicables.

---

## EN — Objective

This document summarizes the known limitations of the v1.0 batch pipeline, v2.0 streaming vertical and v2.1 local PySpark analysis to avoid presenting the project as something it is not yet.

## EN — Synthetic data

The data is synthetic and generated with controlled rules.

Implications:

- it does not represent a real company.
- it should not be used for real business conclusions.
- it is useful to demonstrate pipeline design, quality, modeling and orchestration.

## EN — Local pipeline

The batch pipeline and streaming vertical run locally. The Kafka consumer processes finite batches rather than a continuous service.

It does not include:

- cloud deployment.
- high availability.
- distributed scaling.
- production secret management.
- external monitoring.

## EN — Local data lake

The `raw`, `bronze`, `silver`, `rejected` and `audit` layers live on the local filesystem.

Limitations:

- no data catalog.
- no layer-level permission model.
- no object versioning.
- no S3/MinIO storage in the current scope.
- no robust concurrency control.

## EN — Full snapshot ingestion

Ingestion extracts full tables.

Limitations:

- no CDC.
- no incremental loading.
- no watermark.
- rerunning the same `load_date` replaces outputs.

## EN — Data quality

Rules are deterministic and local.

Limitations:

- no statistical rules.
- no advanced anomaly detection.
- no freshness SLA.
- no automatic rejected-record correction flow.
- audit is a local file, not production observability.

## EN — Warehouse

Batch tables in `warehouse_source` use full refresh / replace. `web_events` uses append with `event_id` deduplication.

Limitations:

- no snapshot history.
- no incremental merge for batch tables.
- a repeated `event_id` is ignored; stored events are not updated.
- `web_events` history assumes the same synthetic generation as `customers` and `products`; changing their seed or volume requires a clean demo.
- no SCD.
- no physical warehouse partitioning.

## EN — dbt

The dbt model is initial.

Limitations:

- small marts.
- no semantic metrics layer.
- no advanced metrics.
- no incremental models.
- no dbt snapshots.
- basic but useful tests.

## EN — Airflow

Airflow is local/dev.

Limitations:

- standalone mode.
- no Celery/Kubernetes.
- no external alerts.
- no SLA.
- no advanced backfills.
- no production user and permission management.

## EN — Local PySpark

- `local[2]` runs up to two tasks on one machine, not a cluster.
- The summary must fit in memory. The pandas comparison also loads the inputs into memory.
- `no_prior_purchase` means there is no record of an earlier payment in the selected snapshot, not that the customer never bought the product.
- Spark detects missing references but cannot distinguish customers or products from different simulations that reuse the same ID.

## EN — Tools outside the current scope

The following are not part of the current scope:

- dashboard.
- MongoDB.
- ML.
- GenAI.
- HDFS.
- MinIO.

These technologies should only be added later if they solve a specific documented problem.

## EN — Main risk

The main project risk is not missing tools, but adding too many before closing the current flow properly.

The priority is for both flows to be clear, reproducible and explainable.
