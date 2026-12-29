# Technical Decisions / Decisiones técnicas

## ES — ¿Por qué estas decisiones?

Los pedidos llegan como una copia completa de la tienda y las visitas como eventos individuales. Esa diferencia explica por qué conservamos formatos raw distintos y por qué las dos cargas del warehouse no funcionan igual.

## ES — TD-001 Datos sintéticos

Un CSV público permite explorar ventas, pero no elegir cuántos clientes, pedidos y pagos relacionados generar. El [generador](../src/synthetic_data/generate_retail_data.py) permite repetir la simulación con la misma configuración. Las distribuciones reflejan sus reglas, no una tienda real.

## ES — TD-002 PostgreSQL como fuente y warehouse local

Para probar restricciones de origen y consultar los resultados con SQL, usamos dos esquemas de PostgreSQL: `public` y `warehouse_source`. Trabajar solo con archivos evitaría mantener una base de datos, pero no permitiría probar esas restricciones. Los esquemas separan las tablas, no los recursos del servidor.

## ES — TD-003 Raw en CSV y JSONL

Escribir únicamente Parquet ahorraría una copia. Conservamos también un CSV por tabla para poder inspeccionar una fila sin herramientas especiales. Como el CSV no conserva los tipos de PostgreSQL, [bronze](ingestion.md) se escribe desde los datos en memoria. Para Kafka, JSONL permite conservar la estructura del mensaje y sus metadatos.

## ES — TD-004 Bronze y silver en Parquet

Si todos los archivos fueran CSV, cada lector tendría que interpretar de nuevo las fechas y los números. Parquet conserva tipos y permite leer solo las columnas necesarias. A cambio, para inspeccionarlo se necesita un lector compatible, como PyArrow.

## ES — TD-005 Separar silver y rejected

Detener el batch al primer error impediría ver el resto de los problemas. [Calidad](data_quality.md) separa las filas por destino y guarda el motivo de cada rechazo. Mantener esos archivos requiere espacio adicional y no significa que se pueda publicar cualquier resultado: siguen vigentes los límites de rechazo del batch.

## ES — TD-006 Audit de calidad

Los logs ayudan a investigar un fallo. Para decidir si una carga puede continuar también necesitamos saber qué validación aprobó los archivos y cuántas filas esperaba. `quality_runs.parquet` y `streaming_quality_runs.parquet` dejan esa evidencia en `data/audit/`. No generan alertas ni coordinan escrituras simultáneas.

## ES — TD-007 dbt para modelado analítico

Con scripts SQL independientes habría que ordenar las consultas y ejecutar sus comprobaciones por separado. En [dbt](warehouse_model.md), `source()` y `ref()` declaran las dependencias entre tablas, vistas y marts. Esto permite reconstruir y probar los modelos, pero requiere configurar el perfil de conexión.

## ES — TD-008 Staging tipado

Un `select *` incorporaría automáticamente cualquier columna nueva. Las vistas `stg_*` enumeran los campos y fijan sus tipos con `cast`. Algunos tipos ya coinciden, pero un cambio de contrato queda visible al revisar el SQL.

## ES — TD-009 Airflow solo orquesta

El Makefile basta para ejecutar el batch. [Airflow](orchestration.md) añade historial, logs y reintentos por tarea a costa de ejecutar otro servicio. Como el DAG llama a las mismas interfaces de línea de comandos, no hay una segunda versión de las reglas de negocio.

## ES — TD-010 Docker Compose único con servicios seleccionables

En lugar de mantener varios archivos Compose, el [Makefile](../Makefile) selecciona servicios del mismo proyecto: `make up` inicia PostgreSQL, `make airflow-up` añade Airflow y `make kafka-up` inicia los tres brokers. Esta separación vale para el arranque: `make down` elimina los contenedores de todo el proyecto.

## ES — TD-011 Reemplazo completo del batch

Cada extracción contiene tablas completas. Añadir sus filas al final duplicaría pedidos ya cargados. El cargador reemplaza las filas de las seis tablas dentro de una transacción, sin eliminar las tablas de las que dependen las vistas. El warehouse no guarda versiones anteriores del batch.

## ES — TD-012 Append idempotente para eventos

Reemplazar `web_events` en cada carga borraría visitas anteriores. `event_id` es la clave primaria y `ON CONFLICT DO NOTHING` permite [repetir la carga](idempotency.md) sin duplicarlas. También implica que reenviar un evento con cambios no corrige la versión almacenada.

## ES — TD-013 PySpark local sobre silver

Para relacionar visitas y pagos anteriores queremos elegir una carga y unos lotes concretos sin sustituir el contenido del warehouse. [PySpark](spark_local.md) lee esos Parquet en `local[2]`. `--compare-pandas` repite el cálculo con pandas y verifica los recuentos. Ambos se ejecutan en un solo equipo y, para comparar, todas las entradas deben caber en memoria.

## ES — TD-014 Delta Lake solo en Gold

Queremos comparar cómo cambia el informe al incorporar nuevas visitas. [Delta Lake](delta_lake.md) publica el mismo cálculo de Spark en una tabla por fecha batch. Elegimos `MERGE` porque el cálculo ya incluye todos los lotes seleccionados: añadir sus filas duplicaría grupos. Cada publicación guarda en el historial qué archivos y validaciones se usaron.

Bronze y silver siguen en Parquet. Así reutilizamos sus controles de calidad y mantenemos la [salida Parquet por selección](idempotency.md) para comparar lotes sin cambiar Gold.

---

## EN — Why these choices?

Orders arrive as a full snapshot and visits as individual events. This difference explains why we keep different raw formats and use two warehouse loading strategies.

## EN — TD-001 Synthetic data

A public CSV lets us explore sales but not choose how many related customers, orders and payments to create. The [generator](../src/synthetic_data/generate_retail_data.py) reproduces the simulation given the same settings. Distributions reflect its rules, not a real store.

## EN — TD-002 PostgreSQL as source and local warehouse

Two PostgreSQL schemas, `public` and `warehouse_source`, let us test source constraints and query results in SQL. Files alone would avoid running a database but would not exercise those constraints. Schemas separate tables, not server resources.

## EN — TD-003 Raw CSV and JSONL

Writing only Parquet would save a copy. We also keep a CSV per table to inspect a row without special tools. Since CSV does not preserve PostgreSQL types, [bronze](ingestion.md) is written from the in-memory data. For Kafka, JSONL retains message structure and metadata.

## EN — TD-004 Bronze and silver in Parquet

With CSV throughout, every reader would have to infer dates and numbers again. Parquet retains types and lets readers select only the columns they need. Inspecting it requires a compatible reader such as PyArrow.

## EN — TD-005 Separate silver and rejected

Stopping the batch at the first error would hide the remaining problems. [Quality](data_quality.md) separates rows by destination and records each rejection reason. Keeping these files costs extra space and does not guarantee publication: batch rejection limits still apply.

## EN — TD-006 Quality audit

Logs help investigate failures. To decide whether a load can proceed, we also need the validation that approved the files and the expected row counts. `quality_runs.parquet` and `streaming_quality_runs.parquet` record this in `data/audit/`. They do not generate alerts or coordinate concurrent writes.

## EN — TD-007 dbt for analytical modeling

Standalone SQL scripts would require ordering queries and running checks separately. In [dbt](warehouse_model.md), `source()` and `ref()` declare dependencies between tables, views and marts. This supports rebuilding and testing models but requires a connection profile.

## EN — TD-008 Typed staging

A `select *` would silently include new columns. The `stg_*` views list fields and set their types with `cast`. Some types already match, but contract changes become visible in SQL review.

## EN — TD-009 Airflow only orchestrates

The Makefile is enough to run the batch. [Airflow](orchestration.md) adds history, logs and per-task retries at the cost of another service. The DAG calls the same command-line interfaces, avoiding a second implementation of business rules.

## EN — TD-010 Single Docker Compose with selectable services

Instead of maintaining separate Compose files, the [Makefile](../Makefile) selects services in one project: `make up` starts PostgreSQL, `make airflow-up` includes Airflow and `make kafka-up` starts the three brokers. Startup is selective, but `make down` removes containers across the project.

## EN — TD-011 Full batch refresh

Each extraction contains full tables. Appending them would duplicate existing orders. The loader replaces rows in all six tables in one transaction without dropping the tables that views depend on. The warehouse retains no previous batch versions.

## EN — TD-012 Idempotent event append

Replacing `web_events` on every load would erase earlier visits. The `event_id` primary key and `ON CONFLICT DO NOTHING` allow [reloading](idempotency.md) without duplicates. Resending an event with changes will not correct the stored version either.

## EN — TD-013 Local PySpark over silver

Linking visits to earlier payments requires selecting a snapshot and specific event runs without replacing warehouse data. [PySpark](spark_local.md) reads those Parquet files in `local[2]`. `--compare-pandas` repeats the calculation in pandas and checks counts. Both run on one machine, and comparison requires all inputs to fit in memory.

## EN — TD-014 Delta Lake only in Gold

We want to compare how the report changes as new visits arrive. [Delta Lake](delta_lake.md) publishes the same Spark calculation to one table per batch date. We chose `MERGE` because the calculation already includes every selected run: appending the rows would duplicate groups. The history records which files and quality checks each publication used.

Bronze and silver stay in Parquet. This lets us reuse the existing quality checks and keep the [per-selection Parquet output](idempotency.md) for comparing runs without changing Gold.
