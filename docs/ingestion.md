# Ingesta de PostgreSQL / PostgreSQL ingestion

## ES — Cómo evitar que un pago aparezca sin su pedido

La extracción lee las seis [tablas de la tienda](source_model.md) una tras otra. ¿Qué pasa si otra conexión confirma el pedido 105 y su pago después de leer `orders`, pero antes de leer `payments`? Si cada consulta viera los últimos cambios, la copia podría incluir el pago sin incluir el pedido.

[La ingesta](../src/ingest/postgres_to_lake.py) usa una sola conexión de SQLAlchemy y una transacción para leer las tablas completas con pandas. Hay dos garantías distintas:

- **Solo lectura** impide que la propia ingesta modifique la fuente. Otras conexiones sí pueden escribir.
- **`REPEATABLE READ`** mantiene la misma vista de los datos (*snapshot*) desde la primera consulta. En el ejemplo, la extracción actual no ve ni el pedido ni el pago. La siguiente puede ver ambos.

Los seis DataFrames deben caber en memoria. Una vez leídos, se cierra la transacción y se escriben los archivos. Así PostgreSQL no tiene que mantener la misma vista durante la escritura en disco.

## ES — Dos archivos a partir de la misma lectura

| Capa | Ejemplo para pedidos | Uso |
|---|---|---|
| raw | `data/raw/postgres/orders/load_date=2026-01-01/orders.csv` | Inspeccionar las columnas de origen sin índice de pandas ni metadatos adicionales. |
| bronze | `data/bronze/postgres/orders/load_date=2026-01-01/orders.parquet` | Conservar tipos y metadatos para [validar la carga](data_quality.md). |

El batch no vuelve a leer el CSV para construir bronze. Ambas salidas parten del mismo DataFrame. Esto evita inferir de nuevo tipos como fechas y números a partir de texto. A diferencia del [flujo Kafka](streaming.md), aquí raw no es una entrada de la conversión.

| Columna | Descripción |
|---|---|
| `ingestion_id` | UUID común a las tablas de una misma ejecución |
| `ingested_at` | timestamp UTC de ingesta |
| `source_system` | sistema fuente, `postgres` |
| `source_table` | tabla fuente original |

## ES — Ejecutar y repetir una carga

Con PostgreSQL ya poblado, elige **uno** de estos comandos. Make y Python ofrecen la misma operación, con fecha UTC actual por defecto o con una fecha explícita:

```bash
make ingest-lake
make ingest-lake LOAD_DATE=2026-01-01
python -m src.ingest.postgres_to_lake
python -m src.ingest.postgres_to_lake --load-date 2026-01-01
```

`load_date` elige la carpeta de destino. No filtra los pedidos del día ni recupera el estado histórico de PostgreSQL. Repetir una fecha vuelve a extraer las seis tablas, reemplaza sus archivos y genera otro `ingestion_id`. Después hay que repetir calidad.

**Límite de la garantía:** la transacción protege la lectura, no la escritura de los doce archivos. Si se interrumpe una carga, algunas tablas pueden conservar el ID anterior. Calidad bloquea la mezcla de IDs antes de publicar silver. No hay bloqueo entre procesos que escriban la misma fecha ni ingesta incremental. Véase [reejecuciones](idempotency.md).

---

## EN — Keeping an order and its payment together

Extraction reads the six [store tables](source_model.md) in sequence. What if another connection commits order 105 and its payment after ingestion reads `orders` but before it reads `payments`? If every query saw the most recent changes, the copy could contain the payment without its order.

[Ingestion](../src/ingest/postgres_to_lake.py) reads all six tables into pandas using one SQLAlchemy connection and one transaction. Two settings serve different purposes:

- **Read-only** prevents ingestion itself from changing the source. Other connections can still write.
- **`REPEATABLE READ`** keeps a consistent view of the data (a *snapshot*) from the first query. In this example the current extraction sees neither record. The next one can see both.

All six DataFrames must fit in memory. Ingestion closes the transaction before writing files, so PostgreSQL does not have to maintain the snapshot during disk writes.

## EN — Two files from one read

| Layer | Example for orders | Purpose |
|---|---|---|
| raw | `data/raw/postgres/orders/load_date=2026-01-01/orders.csv` | Inspect source columns without a pandas index or extra metadata. |
| bronze | `data/bronze/postgres/orders/load_date=2026-01-01/orders.parquet` | Preserve types and metadata for [quality checks](data_quality.md). |

Batch ingestion does not read the CSV back to create bronze. Both outputs start from the same DataFrame, so dates and numbers do not have to be inferred again from text. Unlike the [Kafka flow](streaming.md), raw is not an input to this conversion.

| Column | Description |
|---|---|
| `ingestion_id` | UUID shared by tables in the same run |
| `ingested_at` | UTC ingestion timestamp |
| `source_system` | source system, `postgres` |
| `source_table` | original source table |

## EN — Running and repeating an extraction

With PostgreSQL populated, choose **one** command. Make and Python perform the same operation, using today's UTC date by default or an explicit date:

```bash
make ingest-lake
make ingest-lake LOAD_DATE=2026-01-01
python -m src.ingest.postgres_to_lake
python -m src.ingest.postgres_to_lake --load-date 2026-01-01
```

`load_date` selects the output directory. It does not filter orders by day or recover a past PostgreSQL state. Reusing the date extracts all six tables again, replaces their files and creates a new `ingestion_id`. Run quality again afterwards.

**Scope of the guarantee:** the transaction protects the read, not the twelve file writes. An interruption can leave some tables with the old ID. Quality blocks mixed IDs before publishing silver. There is no lock between writers targeting the same date and no incremental ingestion. See [reruns](idempotency.md).
