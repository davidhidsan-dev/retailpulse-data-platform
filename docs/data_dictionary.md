# Data Dictionary / Diccionario de Datos

## ES — Tablas fuente

Estas seis tablas pasan de PostgreSQL al lake, al warehouse y a las vistas de staging de dbt. La última columna indica el tipo en el [esquema de origen](../sql/source_schema.sql), no el tipo inferido al abrir un CSV. Todos los campos de estas tablas son obligatorios. Las claves y relaciones se detallan en el [modelo fuente](source_model.md).

### `customers`

| Campo | Descripción | Tipo SQL de origen |
|---|---|---|
| `customer_id` | Identificador técnico del cliente. | `INTEGER` |
| `first_name` | Nombre sintético del cliente. | `VARCHAR(100)` |
| `last_name` | Apellido sintético del cliente. | `VARCHAR(100)` |
| `email` | Email sintético único del cliente. | `VARCHAR(255)` |
| `country` | País asociado al cliente. | `VARCHAR(100)` |
| `city` | Ciudad asociada al cliente. | `VARCHAR(100)` |
| `synthetic_behavior_segment` | Etiqueta sintética usada por el generador para simular patrones. No es un segmento real de negocio. | `VARCHAR(20)` |
| `created_at` | Fecha de creación del cliente. | `TIMESTAMPTZ` |

### `products`

| Campo | Descripción | Tipo SQL de origen |
|---|---|---|
| `product_id` | Identificador técnico del producto. | `INTEGER` |
| `sku` | Identificador comercial único del producto. | `VARCHAR(50)` |
| `product_name` | Nombre sintético del producto. | `VARCHAR(255)` |
| `category` | Categoría del producto. | `VARCHAR(100)` |
| `unit_price` | Precio vigente del producto en el catálogo sintético. | `NUMERIC(12, 2)` |
| `created_at` | Fecha de creación del producto. | `TIMESTAMPTZ` |

### `inventory`

| Campo | Descripción | Tipo SQL de origen |
|---|---|---|
| `product_id` | Producto al que pertenece el registro de inventario. | `INTEGER` |
| `stock_quantity` | Unidades disponibles. | `INTEGER` |
| `reorder_level` | Umbral de reposición. | `INTEGER` |
| `updated_at` | Fecha de actualización del inventario. | `TIMESTAMPTZ` |

### `orders`

| Campo | Descripción | Tipo SQL de origen |
|---|---|---|
| `order_id` | Identificador técnico del pedido. | `INTEGER` |
| `customer_id` | Cliente asociado al pedido. | `INTEGER` |
| `order_date` | Fecha del pedido. | `TIMESTAMPTZ` |
| `order_status` | Estado del pedido. Valores esperados: `completed`, `cancelled`, `refunded`, `pending`. | `VARCHAR(20)` |
| `country` | País asociado al pedido. | `VARCHAR(100)` |

### `order_items`

| Campo | Descripción | Tipo SQL de origen |
|---|---|---|
| `order_item_id` | Identificador técnico de la línea de pedido. | `INTEGER` |
| `order_id` | Pedido al que pertenece la línea. | `INTEGER` |
| `product_id` | Producto vendido en la línea. | `INTEGER` |
| `quantity` | Número de unidades vendidas. | `INTEGER` |
| `unit_price` | Precio unitario aplicado a la línea. | `NUMERIC(12, 2)` |
| `line_total` | Total de línea, calculado como `quantity * unit_price`. | `NUMERIC(14, 2)` |

### `payments`

| Campo | Descripción | Tipo SQL de origen |
|---|---|---|
| `payment_id` | Identificador técnico del pago. | `INTEGER` |
| `order_id` | Pedido asociado al pago. | `INTEGER` |
| `payment_method` | Método de pago. Valores esperados: `credit_card`, `paypal`, `bank_transfer`, `gift_card`. | `VARCHAR(30)` |
| `payment_status` | Estado del pago. Valores esperados: `paid`, `failed`, `refunded`, `pending`. | `VARCHAR(20)` |
| `payment_amount` | Importe del pago. | `NUMERIC(14, 2)` |
| `payment_date` | Fecha del pago. | `TIMESTAMPTZ` |

## ES — Eventos web Kafka

En raw, el JSON separa `payload` (evento) y `kafka` (transporte). Bronze los convierte en columnas: `payload.event_id` pasa a `event_id` y `kafka.offset` a `kafka_offset`. La columna «Capa» señala dónde se conserva la información, aunque cambie su representación. En dbt se refiere a staging; cada mart selecciona sus propios campos.

| Campo | Descripción | Capa |
|---|---|---|
| `event_id` | UUID único del evento web y clave idempotente del warehouse. | raw / bronze / silver / warehouse / dbt |
| `event_type` | Tipo de evento: `product_view` o `add_to_cart`. | raw / bronze / silver / warehouse / dbt |
| `occurred_at` | Momento UTC del evento en el tiempo de negocio simulado. | raw / bronze / silver / warehouse / dbt |
| `session_id` | Sesión usada también como message key de Kafka. | raw / bronze / silver / warehouse / dbt |
| `customer_id` | Cliente de la sesión; puede ser nulo para navegación anónima. | raw / bronze / silver / warehouse / dbt |
| `product_id` | Producto referenciado por el evento. | raw / bronze / silver / warehouse / dbt |
| `kafka_topic` | Topic del mensaje consumido. | raw / bronze / silver / warehouse / dbt |
| `kafka_partition` | Partición Kafka del mensaje. | raw / bronze / silver / warehouse / dbt |
| `kafka_offset` | Posición del mensaje dentro de su partición. | raw / bronze / silver / warehouse / dbt |
| `kafka_timestamp` | Timestamp `CreateTime` conservado por Kafka. | raw / bronze / silver / warehouse / dbt |
| `kafka_key` | Key del mensaje; en este flujo coincide con `session_id`. | raw / bronze / silver / warehouse / dbt |
| `customer_id_raw_value` | Escalar JSON original de `customer_id` antes de normalizarlo. | bronze / rejected |
| `product_id_raw_value` | Escalar JSON original de `product_id` antes de normalizarlo. | bronze / rejected |
| `kafka_partition_raw_value` | Escalar JSON original de la partición antes de normalizarlo. | bronze / rejected |
| `kafka_offset_raw_value` | Escalar JSON original del offset antes de normalizarlo. | bronze / rejected |

## ES — Columnas técnicas de bronze

| Campo | Descripción |
|---|---|
| `ingestion_id` | UUID común a las tablas ingeridas en una misma ejecución. |
| `ingested_at` | Timestamp UTC de ingesta. |
| `source_system` | Sistema origen: `postgres` o `kafka`. |
| `source_table` | Nombre de la tabla fuente original. |
| `source_file` | Nombre del JSONL de origen. Se conserva desde bronze hasta staging y `fact_web_events`. |

## ES — Columnas técnicas de silver

| Campo | Descripción |
|---|---|
| `quality_run_id` | UUID de la validación de calidad. |
| `quality_checked_at` | Timestamp UTC de validación. |

Silver conserva los metadatos de ingesta de bronze, pero no sus columnas `*_raw_value` de diagnóstico.

## ES — Columnas técnicas de rejected

| Campo | Descripción |
|---|---|
| `quality_run_id` | UUID de la validación de calidad. |
| `quality_checked_at` | Timestamp UTC de validación. |
| `rejection_reason` | Motivo o motivos por los que la fila fue rechazada. |

Rejected conserva las columnas originales y las columnas técnicas necesarias para trazabilidad.

## ES — Audit

Archivo:

```text
data/audit/quality_runs.parquet
```

| Campo | Descripción |
|---|---|
| `quality_run_id` | UUID de la ejecución de calidad. |
| `quality_checked_at` | Timestamp UTC de validación. |
| `load_date` | Fecha lógica de carga validada. |
| `source_system` | Sistema origen. |
| `table_name` | Tabla validada. |
| `input_rows` | Filas de entrada. |
| `valid_rows` | Filas válidas. |
| `rejected_rows` | Filas rechazadas. |
| `rejection_rate` | Proporción de filas rechazadas sobre las filas de entrada, entre `0` y `1`. |
| `status` | `passed`, `warning` o `failed`. |

En `data/audit/streaming_quality_runs.parquet`, la unidad es un archivo por ejecución. Se mantienen los campos de calidad, sistema, recuentos, tasa y estado. En lugar de `load_date` y `table_name` se usan:

| Campo | Descripción |
|---|---|
| `event_date`, `run_id` | Día UTC del evento y lote de consumo. Identifican el archivo. |
| `source_table` | `web_events`. |
| `ingestion_id` | Conversión de raw a bronze. No es el identificador de consumo. |
| `error_message` | Error de validación del archivo, si lo hay. Los motivos por fila están en `rejection_reason`. |

## ES — Marts dbt

| Modelo | Grano | Descripción |
|---|---|---|
| `dim_customer` | una fila por `customer_id` | Dimensión inicial de clientes. |
| `dim_product` | una fila por `product_id` | Dimensión inicial de productos. |
| `dim_date` | una fila por día | Dimensión calendario basada en fechas de pedido. |
| `fact_sales` | una fila por `order_item_id` | Hecho de ventas a nivel línea de pedido. |
| `fact_inventory` | una fila por `product_id` | Snapshot analítico de inventario por producto. |
| `fact_web_events` | una fila por `event_id` | Hecho de comportamiento web validado. |
| `fact_web_sessions` | una fila por `session_id` | Resumen de actividad y productos por sesión. |

## ES — Actividad de compra y navegación (PySpark)

En `data/analytics/purchase_activity/` cada fila representa una combinación observada de los cuatro primeros campos. La fecha de la carpeta (`load_date`) identifica la carga batch, no el día de la visita.

| Campo | Tipo | Significado |
|---|---|---|
| `event_date` | date | Día UTC de la acción, obtenido de `occurred_at`. |
| `category` | string | Categoría del producto en la carga batch seleccionada. |
| `event_type` | string | Vista de producto (`product_view`) o acción de añadir al carrito (`add_to_cart`). |
| `purchase_history` | string | Compra anterior observada (`prior_purchase`), sin compra anterior observada (`no_prior_purchase`) o cliente sin identificar (`anonymous`). |
| `event_count` | int64 | Número de eventos distintos del grupo. No es un recuento de clientes ni de ventas. |

La [tabla Gold](delta_lake.md) tiene las mismas cinco columnas. La ruta, `quality_run_id`, `ingestion_id` y `valid_rows` de cada entrada se guardan en `retailpulse.inputs` en Parquet y en `userMetadata` de la publicación en Delta. [Ejemplo de cálculo](spark_local.md).

## ES — Nota sobre tipos

Los modelos `stg_*` de dbt aplican casts explícitos para definir el contrato analítico. Los IDs relacionales son enteros positivos compatibles con PostgreSQL `INTEGER`; `event_id` y `session_id` son texto; los importes son numéricos, los timestamps están tipados y los campos descriptivos son texto.

---

## EN — Source tables

These six tables flow from PostgreSQL through the lake and warehouse to dbt staging views. The last column gives the type in the [source schema](../sql/source_schema.sql), not the type inferred from CSV. All fields in these tables are required. See the [source model](source_model.md) for keys and relationships.

### `customers`

| Field | Description | Source SQL type |
|---|---|---|
| `customer_id` | Technical customer identifier. | `INTEGER` |
| `first_name` | Synthetic customer first name. | `VARCHAR(100)` |
| `last_name` | Synthetic customer last name. | `VARCHAR(100)` |
| `email` | Unique synthetic customer email. | `VARCHAR(255)` |
| `country` | Customer country. | `VARCHAR(100)` |
| `city` | Customer city. | `VARCHAR(100)` |
| `synthetic_behavior_segment` | Synthetic generator label used to simulate patterns. It is not a real business segment. | `VARCHAR(20)` |
| `created_at` | Customer creation date. | `TIMESTAMPTZ` |

### `products`

| Field | Description | Source SQL type |
|---|---|---|
| `product_id` | Technical product identifier. | `INTEGER` |
| `sku` | Unique commercial product identifier. | `VARCHAR(50)` |
| `product_name` | Synthetic product name. | `VARCHAR(255)` |
| `category` | Product category. | `VARCHAR(100)` |
| `unit_price` | Current product price in the synthetic catalog. | `NUMERIC(12, 2)` |
| `created_at` | Product creation date. | `TIMESTAMPTZ` |

### `inventory`

| Field | Description | Source SQL type |
|---|---|---|
| `product_id` | Product linked to the inventory record. | `INTEGER` |
| `stock_quantity` | Available units. | `INTEGER` |
| `reorder_level` | Reorder threshold. | `INTEGER` |
| `updated_at` | Inventory update date. | `TIMESTAMPTZ` |

### `orders`

| Field | Description | Source SQL type |
|---|---|---|
| `order_id` | Technical order identifier. | `INTEGER` |
| `customer_id` | Customer linked to the order. | `INTEGER` |
| `order_date` | Order date. | `TIMESTAMPTZ` |
| `order_status` | Order status. Expected values: `completed`, `cancelled`, `refunded`, `pending`. | `VARCHAR(20)` |
| `country` | Order country. | `VARCHAR(100)` |

### `order_items`

| Field | Description | Source SQL type |
|---|---|---|
| `order_item_id` | Technical order-line identifier. | `INTEGER` |
| `order_id` | Parent order. | `INTEGER` |
| `product_id` | Product sold in the line. | `INTEGER` |
| `quantity` | Number of units sold. | `INTEGER` |
| `unit_price` | Unit price applied to the line. | `NUMERIC(12, 2)` |
| `line_total` | Line total, calculated as `quantity * unit_price`. | `NUMERIC(14, 2)` |

### `payments`

| Field | Description | Source SQL type |
|---|---|---|
| `payment_id` | Technical payment identifier. | `INTEGER` |
| `order_id` | Order linked to the payment. | `INTEGER` |
| `payment_method` | Payment method. Expected values: `credit_card`, `paypal`, `bank_transfer`, `gift_card`. | `VARCHAR(30)` |
| `payment_status` | Payment status. Expected values: `paid`, `failed`, `refunded`, `pending`. | `VARCHAR(20)` |
| `payment_amount` | Payment amount. | `NUMERIC(14, 2)` |
| `payment_date` | Payment date. | `TIMESTAMPTZ` |

## EN — Kafka web events

Raw JSON separates `payload` (event) from `kafka` (transport). Bronze flattens them: `payload.event_id` becomes `event_id` and `kafka.offset` becomes `kafka_offset`. The layer column tracks information even when its representation changes. For dbt it refers to staging; individual marts select their own fields.

| Field | Description | Layer |
|---|---|---|
| `event_id` | Unique web-event UUID and idempotent warehouse key. | raw / bronze / silver / warehouse / dbt |
| `event_type` | Event type: `product_view` or `add_to_cart`. | raw / bronze / silver / warehouse / dbt |
| `occurred_at` | UTC event time in the simulated business timeline. | raw / bronze / silver / warehouse / dbt |
| `session_id` | Session identifier also used as the Kafka message key. | raw / bronze / silver / warehouse / dbt |
| `customer_id` | Session customer; nullable for anonymous browsing. | raw / bronze / silver / warehouse / dbt |
| `product_id` | Product referenced by the event. | raw / bronze / silver / warehouse / dbt |
| `kafka_topic` | Topic of the consumed message. | raw / bronze / silver / warehouse / dbt |
| `kafka_partition` | Kafka partition containing the message. | raw / bronze / silver / warehouse / dbt |
| `kafka_offset` | Message position within its partition. | raw / bronze / silver / warehouse / dbt |
| `kafka_timestamp` | Kafka-preserved `CreateTime` timestamp. | raw / bronze / silver / warehouse / dbt |
| `kafka_key` | Message key; it matches `session_id` in this flow. | raw / bronze / silver / warehouse / dbt |
| `customer_id_raw_value` | Original JSON scalar for `customer_id` before normalization. | bronze / rejected |
| `product_id_raw_value` | Original JSON scalar for `product_id` before normalization. | bronze / rejected |
| `kafka_partition_raw_value` | Original JSON scalar for the partition before normalization. | bronze / rejected |
| `kafka_offset_raw_value` | Original JSON scalar for the offset before normalization. | bronze / rejected |

## EN — Bronze technical columns

| Field | Description |
|---|---|
| `ingestion_id` | UUID shared by tables ingested in the same run. |
| `ingested_at` | UTC ingestion timestamp. |
| `source_system` | Source system: `postgres` or `kafka`. |
| `source_table` | Original source table name. |
| `source_file` | Source JSONL filename. Retained from bronze through staging and in `fact_web_events`. |

## EN — Silver technical columns

| Field | Description |
|---|---|
| `quality_run_id` | Quality validation UUID. |
| `quality_checked_at` | UTC validation timestamp. |

Silver keeps bronze ingestion metadata, but not its diagnostic `*_raw_value` columns.

## EN — Rejected technical columns

| Field | Description |
|---|---|
| `quality_run_id` | Quality validation UUID. |
| `quality_checked_at` | UTC validation timestamp. |
| `rejection_reason` | Reason or reasons why the row was rejected. |

Rejected keeps original columns and the technical fields needed for traceability.

## EN — Audit

File:

```text
data/audit/quality_runs.parquet
```

| Field | Description |
|---|---|
| `quality_run_id` | Quality run UUID. |
| `quality_checked_at` | UTC validation timestamp. |
| `load_date` | Validated logical load date. |
| `source_system` | Source system. |
| `table_name` | Validated table. |
| `input_rows` | Input rows. |
| `valid_rows` | Valid rows. |
| `rejected_rows` | Rejected rows. |
| `rejection_rate` | Proportion of rejected rows over input rows, between `0` and `1`. |
| `status` | `passed`, `warning` or `failed`. |

In `data/audit/streaming_quality_runs.parquet` the unit is one file per validation run. Quality fields, source system, counts, rate and status remain. Instead of `load_date` and `table_name`, the file uses:

| Field | Description |
|---|---|
| `event_date`, `run_id` | UTC event day and consumer run. Together they identify the file. |
| `source_table` | `web_events`. |
| `ingestion_id` | Raw-to-bronze conversion, distinct from the consumer run. |
| `error_message` | File validation error, if any. Row-level reasons are in `rejection_reason`. |

## EN — dbt marts

| Model | Grain | Description |
|---|---|---|
| `dim_customer` | one row per `customer_id` | Initial customer dimension. |
| `dim_product` | one row per `product_id` | Initial product dimension. |
| `dim_date` | one row per day | Calendar dimension based on order dates. |
| `fact_sales` | one row per `order_item_id` | Sales fact at order-line level. |
| `fact_inventory` | one row per `product_id` | Analytical inventory snapshot by product. |
| `fact_web_events` | one row per `event_id` | Validated web-behavior fact. |
| `fact_web_sessions` | one row per `session_id` | Session activity and product summary. |

## EN — Web activity and purchase history (PySpark)

Each row in `data/analytics/purchase_activity/` represents an observed combination of the first four fields. The directory date (`load_date`) identifies the batch load, not the visit date.

| Field | Type | Meaning |
|---|---|---|
| `event_date` | date | UTC day of the action, derived from `occurred_at`. |
| `category` | string | Product category in the selected batch. |
| `event_type` | string | Product view (`product_view`) or cart addition (`add_to_cart`). |
| `purchase_history` | string | Earlier purchase observed (`prior_purchase`), none observed (`no_prior_purchase`) or unidentified customer (`anonymous`). |
| `event_count` | int64 | Distinct events in this group, not customers or sales. |

The [Gold table](delta_lake.md) has the same five columns. Each input path, `quality_run_id`, `ingestion_id` and `valid_rows` is recorded in Parquet's `retailpulse.inputs` or the Delta write's `userMetadata`. [Worked example](spark_local.md).

## EN — Type note

dbt `stg_*` models apply explicit casts to define the analytical contract. Relational IDs are positive PostgreSQL-compatible integers; `event_id` and `session_id` are text; amounts are numeric, timestamps are typed and descriptive fields are text.
