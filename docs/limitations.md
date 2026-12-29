# Limitations / Limitaciones

## ES — Cómo interpretar los resultados

Si el análisis de Spark clasifica una visita como `no_prior_purchase`, significa que **no encontró un pago anterior** para ese cliente y producto en la carga elegida. No demuestra que el cliente nunca haya comprado el producto. Si la visita es anónima, ni siquiera podemos hacer esa comparación.

Los [datos sintéticos](source_model.md) permiten comprobar que el pipeline conserva relaciones, importes y eventos. Las frecuencias de compra reflejan las reglas del generador. No representan la demanda de una empresa real.

### Qué puede cambiar al repetir la demo

| Situación | Consecuencia |
|---|---|
| Extraer de nuevo la misma `load_date` | Se lee el estado actual completo. La fecha nombra una partición, no recupera el estado de la tienda en el pasado. No se capturan cambios individuales (CDC) ni se guarda una marca de progreso para extraer solo novedades. |
| Regenerar la tienda conservando los eventos | Un ID antiguo puede desaparecer o referirse ahora a otra persona o producto. Spark detecta referencias ausentes, pero no la reutilización de un ID válido. Conviene [reiniciar la demo](runbook.md) al cambiar de simulación. |
| Recargar el warehouse | El batch sustituye la carga anterior. Los eventos se acumulan por `event_id`; repetir uno no actualiza su contenido. |
| Superar los controles de calidad | Se cumplen las [reglas definidas](data_quality.md). No se comprueba si el volumen es estadísticamente anómalo ni si los datos llegaron a tiempo. Los rechazos requieren revisión manual. |

El [modelo dbt](warehouse_model.md) no conserva versiones históricas de las dimensiones. Si un producto cambia de categoría, no se puede reconstruir la anterior a partir de `dim_product`. No hay snapshots de dbt, modelos incrementales, particionado físico del warehouse ni una capa común que defina métricas de negocio para todos los consumidores.

### Hasta dónde llega el historial de Gold

[Delta Lake](delta_lake.md) conserva versiones del **informe**, no de la tienda. La transacción protege una tabla Gold, no los Parquet de entrada ni PostgreSQL. `make reset-demo` conserva Gold: si cambias de simulación, usa otra fecha batch o una raíz de datos distinta.

Para leer una versión anterior hacen falta sus archivos. `maintain` compacta los archivos con `OPTIMIZE` y simula `VACUUM` sin borrar nada. Un borrado real impediría leer las versiones que dependan de los archivos eliminados.

### Qué implica ejecutar en local

- **Almacenamiento.** Los archivos del lake y la auditoría comparten el sistema de archivos local. No hay catálogo, permisos gestionados por capa, versionado de objetos ni bloqueo entre procesos. Consulta [qué se reemplaza en cada paso](idempotency.md) antes de repetir una ejecución.
- **Kafka.** Se puede detener un broker para observar la recuperación, pero los tres comparten el mismo equipo. No hay protección frente a la pérdida de ese equipo. El consumidor procesa lotes finitos y los mensajes se pierden al eliminar los contenedores.
- **Airflow.** El modo `standalone` permite revisar cada tarea del batch. No hay recuperación automática de fechas atrasadas, alertas externas, garantías de plazo (SLA) ni gestión de usuarios y secretos de producción.
- **[PySpark](spark_local.md).** Tanto en local como en el clúster, el resumen final debe caber en la memoria del proceso que reúne los resultados. Para comparar con pandas, también deben caber los datos de entrada.
- **[Spark Standalone](spark_standalone.md).** Todos los workers comparten el procesador, la memoria y el disco de un mismo equipo. Los tiempos no indican cuánto se ganaría al añadir máquinas independientes. Si se detiene un worker, otro puede retomar sus tareas. Si falla el equipo, se detiene todo el clúster.

---

## EN — Interpreting the results

If Spark labels a visit `no_prior_purchase`, it means **no earlier payment was found** for that customer and product in the selected snapshot. It does not prove that the customer never bought the product. For an anonymous visit, we cannot even make that comparison.

[Synthetic data](source_model.md) lets us check whether the pipeline preserves relationships, amounts and events. Purchase frequencies reflect the generator's rules. They do not represent demand at a real company.

### What can change when repeating the demo

| Situation | Consequence |
|---|---|
| Extracting the same `load_date` again | The full current state is read. The date labels a partition; it does not restore the store to an earlier state. There is no change data capture (CDC) or watermark to fetch only new records. |
| Regenerating the store while keeping events | An old ID may disappear or refer to a different person or product. Spark detects missing references, but not reuse of a valid ID. [Reset the demo](runbook.md) when switching simulations. |
| Reloading the warehouse | The batch replaces the previous snapshot. Events accumulate by `event_id`; replaying one does not update its contents. |
| Passing quality checks | The data meets the [defined rules](data_quality.md). Checks do not detect statistically unusual volumes or measure whether data arrived on time. Rejected rows require manual review. |

The [dbt model](warehouse_model.md) does not keep historical versions of dimensions. If a product changes category, `dim_product` cannot tell us the old one. There are no dbt snapshots, incremental models, physical warehouse partitions or shared semantic layer defining business metrics for all consumers.

### What Gold history covers

[Delta Lake](delta_lake.md) versions the **report**, not the store. A transaction protects one Gold table, not the input Parquet files or PostgreSQL. `make reset-demo` keeps Gold: use a different batch date or data root when switching simulations.

Reading a past version requires its files. `maintain` compacts files with `OPTIMIZE` and runs `VACUUM` in dry-run mode without deleting anything. Deleting those files would make versions that depend on them unreadable.

### What running locally means

- **Storage.** Lake files and audit records share the local filesystem. There is no catalog, managed per-layer access, object versioning or cross-process locking. Check [what each step replaces](idempotency.md) before rerunning it.
- **Kafka.** Stopping a broker demonstrates recovery, but all three share a host. They cannot protect against loss of that host. The consumer handles finite batches and removing the containers discards the messages.
- **Airflow.** The `standalone` setup lets you inspect individual batch tasks. There is no automatic catchup, external alerting, service-level agreement (SLA) or production management of users and secrets.
- **[PySpark](spark_local.md).** Whether Spark runs locally or on the cluster, the process that collects the results needs enough memory for the final summary. A comparison with pandas also requires the input data to fit in memory.
- **[Spark Standalone](spark_standalone.md).** All workers share one machine's CPU, memory and disk. The timings cannot predict the benefit of adding separate machines. If one worker stops, another can take over its tasks. If the machine fails, the entire cluster stops.
