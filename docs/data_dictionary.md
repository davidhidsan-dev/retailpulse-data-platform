# Data Dictionary / Diccionario de Datos

## ES — Objetivo

Este diccionario describe las entidades, los campos de negocio y las columnas técnicas de los flujos batch y streaming de RetailPulse.

El proyecto usa datos sintéticos, por lo que las descripciones explican el contrato técnico y analítico del pipeline, no una fuente comercial real.

## ES — Tablas fuente

### `customers`

| Campo | Descripción | Capa |
|---|---|---|
| `customer_id` | Identificador técnico del cliente. | source / lake / warehouse / dbt |
| `first_name` | Nombre sintético del cliente. | source / lake / warehouse / dbt |
| `last_name` | Apellido sintético del cliente. | source / lake / warehouse / dbt |
| `email` | Email sintético único del cliente. | source / lake / warehouse / dbt |
| `country` | País asociado al cliente. | source / lake / warehouse / dbt |
| `city` | Ciudad asociada al cliente. | source / lake / warehouse / dbt |
| `synthetic_behavior_segment` | Etiqueta sintética usada por el generador para simular patrones. No es un segmento real de negocio. | source / lake / warehouse / dbt |
| `created_at` | Fecha de creación del cliente. | source / lake / warehouse / dbt |

### `products`

| Campo | Descripción | Capa |
|---|---|---|
| `product_id` | Identificador técnico del producto. | source / lake / warehouse / dbt |
| `sku` | Identificador comercial único del producto. | source / lake / warehouse / dbt |
| `product_name` | Nombre sintético del producto. | source / lake / warehouse / dbt |
| `category` | Categoría del producto. | source / lake / warehouse / dbt |
| `unit_price` | Precio vigente del producto en el catálogo sintético. | source / lake / warehouse / dbt |
| `created_at` | Fecha de creación del producto. | source / lake / warehouse / dbt |

### `inventory`

| Campo | Descripción | Capa |
|---|---|---|
| `product_id` | Producto al que pertenece el registro de inventario. | source / lake / warehouse / dbt |
| `stock_quantity` | Unidades disponibles. | source / lake / warehouse / dbt |
| `reorder_level` | Umbral de reposición. | source / lake / warehouse / dbt |
| `updated_at` | Fecha de actualización del inventario. | source / lake / warehouse / dbt |

### `orders`

| Campo | Descripción | Capa |
|---|---|---|
| `order_id` | Identificador técnico del pedido. | source / lake / warehouse / dbt |
| `customer_id` | Cliente asociado al pedido. | source / lake / warehouse / dbt |
| `order_date` | Fecha del pedido. | source / lake / warehouse / dbt |
| `order_status` | Estado del pedido. Valores esperados: `completed`, `cancelled`, `refunded`, `pending`. | source / lake / warehouse / dbt |
| `country` | País asociado al pedido. | source / lake / warehouse / dbt |

### `order_items`

| Campo | Descripción | Capa |
|---|---|---|
| `order_item_id` | Identificador técnico de la línea de pedido. | source / lake / warehouse / dbt |
| `order_id` | Pedido al que pertenece la línea. | source / lake / warehouse / dbt |
| `product_id` | Producto vendido en la línea. | source / lake / warehouse / dbt |
| `quantity` | Número de unidades vendidas. | source / lake / warehouse / dbt |
| `unit_price` | Precio unitario aplicado a la línea. | source / lake / warehouse / dbt |
| `line_total` | Total de línea, calculado como `quantity * unit_price`. | source / lake / warehouse / dbt |

### `payments`

| Campo | Descripción | Capa |
|---|---|---|
| `payment_id` | Identificador técnico del pago. | source / lake / warehouse / dbt |
| `order_id` | Pedido asociado al pago. | source / lake / warehouse / dbt |
| `payment_method` | Método de pago. Valores esperados: `credit_card`, `paypal`, `bank_transfer`, `gift_card`. | source / lake / warehouse / dbt |
| `payment_status` | Estado del pago. Valores esperados: `paid`, `failed`, `refunded`, `pending`. | source / lake / warehouse / dbt |
| `payment_amount` | Importe del pago. | source / lake / warehouse / dbt |
| `payment_date` | Fecha del pago. | source / lake / warehouse / dbt |

## ES — Eventos web Kafka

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
| `source_file` | Fichero raw de procedencia; se usa en bronze Kafka. |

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

La calidad de eventos utiliza `data/audit/streaming_quality_runs.parquet`. Conserva los mismos conteos y añade `event_date`, `run_id`, `ingestion_id` y `error_message` para identificar cada fichero Kafka validado.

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

El metadato Parquet `retailpulse.inputs` contiene la ruta, `quality_run_id`, `ingestion_id` y `valid_rows` de cada entrada. No es una columna del resumen. [Ejemplo de cálculo](spark_local.md).

## ES — Nota sobre tipos

Los modelos `stg_*` de dbt aplican casts explícitos para definir el contrato analítico. Los IDs técnicos son enteros positivos compatibles con PostgreSQL `INTEGER`; los importes son numéricos, los timestamps están tipados y los campos descriptivos son texto.

---

## EN — Objective

This dictionary describes the entities, business fields and technical columns in the RetailPulse batch and streaming pipelines.

The project uses synthetic data, so descriptions explain the technical and analytical contract of the pipeline, not a real commercial source.

## EN — Source tables

### `customers`

| Field | Description | Layer |
|---|---|---|
| `customer_id` | Technical customer identifier. | source / lake / warehouse / dbt |
| `first_name` | Synthetic customer first name. | source / lake / warehouse / dbt |
| `last_name` | Synthetic customer last name. | source / lake / warehouse / dbt |
| `email` | Unique synthetic customer email. | source / lake / warehouse / dbt |
| `country` | Customer country. | source / lake / warehouse / dbt |
| `city` | Customer city. | source / lake / warehouse / dbt |
| `synthetic_behavior_segment` | Synthetic generator label used to simulate patterns. It is not a real business segment. | source / lake / warehouse / dbt |
| `created_at` | Customer creation date. | source / lake / warehouse / dbt |

### `products`

| Field | Description | Layer |
|---|---|---|
| `product_id` | Technical product identifier. | source / lake / warehouse / dbt |
| `sku` | Unique commercial product identifier. | source / lake / warehouse / dbt |
| `product_name` | Synthetic product name. | source / lake / warehouse / dbt |
| `category` | Product category. | source / lake / warehouse / dbt |
| `unit_price` | Current product price in the synthetic catalog. | source / lake / warehouse / dbt |
| `created_at` | Product creation date. | source / lake / warehouse / dbt |

### `inventory`

| Field | Description | Layer |
|---|---|---|
| `product_id` | Product linked to the inventory record. | source / lake / warehouse / dbt |
| `stock_quantity` | Available units. | source / lake / warehouse / dbt |
| `reorder_level` | Reorder threshold. | source / lake / warehouse / dbt |
| `updated_at` | Inventory update date. | source / lake / warehouse / dbt |

### `orders`

| Field | Description | Layer |
|---|---|---|
| `order_id` | Technical order identifier. | source / lake / warehouse / dbt |
| `customer_id` | Customer linked to the order. | source / lake / warehouse / dbt |
| `order_date` | Order date. | source / lake / warehouse / dbt |
| `order_status` | Order status. Expected values: `completed`, `cancelled`, `refunded`, `pending`. | source / lake / warehouse / dbt |
| `country` | Order country. | source / lake / warehouse / dbt |

### `order_items`

| Field | Description | Layer |
|---|---|---|
| `order_item_id` | Technical order-line identifier. | source / lake / warehouse / dbt |
| `order_id` | Parent order. | source / lake / warehouse / dbt |
| `product_id` | Product sold in the line. | source / lake / warehouse / dbt |
| `quantity` | Number of units sold. | source / lake / warehouse / dbt |
| `unit_price` | Unit price applied to the line. | source / lake / warehouse / dbt |
| `line_total` | Line total, calculated as `quantity * unit_price`. | source / lake / warehouse / dbt |

### `payments`

| Field | Description | Layer |
|---|---|---|
| `payment_id` | Technical payment identifier. | source / lake / warehouse / dbt |
| `order_id` | Order linked to the payment. | source / lake / warehouse / dbt |
| `payment_method` | Payment method. Expected values: `credit_card`, `paypal`, `bank_transfer`, `gift_card`. | source / lake / warehouse / dbt |
| `payment_status` | Payment status. Expected values: `paid`, `failed`, `refunded`, `pending`. | source / lake / warehouse / dbt |
| `payment_amount` | Payment amount. | source / lake / warehouse / dbt |
| `payment_date` | Payment date. | source / lake / warehouse / dbt |

## EN — Kafka web events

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
| `source_file` | Originating raw file; used by Kafka bronze. |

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

Event quality uses `data/audit/streaming_quality_runs.parquet`. It keeps the same counts and adds `event_date`, `run_id`, `ingestion_id` and `error_message` to identify each validated Kafka file.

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

The Parquet metadata key `retailpulse.inputs` lists each input path, `quality_run_id`, `ingestion_id` and `valid_rows`. It is not a summary column. [Worked example](spark_local.md).

## EN — Type note

dbt `stg_*` models apply explicit casts to define the analytical contract. Technical IDs are positive PostgreSQL-compatible integers; amounts are numeric, timestamps are typed and descriptive fields are text.
