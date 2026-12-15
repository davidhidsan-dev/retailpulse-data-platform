# Warehouse Model / Modelo de Warehouse

## ES — ¿Qué representa una fila de venta?

El [pedido 105](source_model.md) tiene dos productos y un pago de 30 €. En [`fact_sales`](../dbt/models/marts/fact_sales.sql) se conserva el detalle de cada línea. Por eso contar filas no equivale a contar pedidos.

```sql
SELECT COUNT(*) AS order_lines,
       COUNT(DISTINCT order_id) AS orders,
       SUM(line_total) AS amount
FROM analytics.fact_sales
WHERE order_id = 105;
```

Con los datos del ejemplo, el resultado es **2 líneas, 1 pedido y 30 €**. Los importes de tu simulación pueden ser distintos. El modelo une cada línea con su pedido para obtener cliente, fecha y estado, y con el pago para obtener método y estado del cobro. No copia los 30 € en ambas filas.

`fact_sales` también contiene pedidos pendientes, cancelados y reembolsados. Para analizar solo ventas completadas y cobradas, filtra por `order_status = 'completed'` y `payment_status = 'paid'`. La fecha del hecho es `order_date`; el [análisis de compras previas](spark_local.md) usa `payment_date` directamente desde silver.

## ES — Silver y `warehouse_source`

`silver` es la salida de calidad en Parquet. `warehouse_source` es el esquema PostgreSQL que expone esas tablas a dbt.

```text
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
                              │
                              ▼
warehouse_source.<table>
```

La [carga batch](../src/warehouse/load_silver_to_warehouse.py) reemplaza las filas de las seis tablas. Los rechazos y la auditoría se conservan en el lake, fuera del modelo analítico.

Antes de iniciar la transacción, la carga comprueba que la última ejecución de calidad para esa `load_date` aprobó todas las tablas. Verifica también el número de filas y el `quality_run_id` de cada archivo silver. Si falta la auditoría, la ejecución falló o un archivo pertenece a otra ejecución, no modifica el warehouse.

La carga compara también el `ingestion_id` de silver con el de la partición bronze actual. Si bronze se ha vuelto a ingerir para la misma fecha, hay que repetir la validación antes de cargar. Un silver vacío no permite comprobar esta procedencia y tampoco se carga al warehouse.

La recarga conserva las tablas de `warehouse_source`: escribe primero en tablas de carga aisladas y después reemplaza sus filas dentro de una única transacción. Así las vistas staging siguen existiendo durante la recarga. Los marts existentes pueden seguir mostrando la carga anterior hasta ejecutar `make dbt-run`; después de cada carga ejecuta también `make dbt-test`.

### Eventos streaming

La carga de eventos sigue otro contrato: valida la auditoría de `event_date` y `run_id`, compara silver con la ingesta bronze actual y añade las filas a `warehouse_source.web_events`. `event_id` es clave primaria y los conflictos se omiten, por lo que repetir una carga deja el mismo estado final. Rejected y la demo de errores no se cargan automáticamente.

## ES — De las tablas fuente a los marts

Las siete [vistas de staging](../dbt/models/staging) leen con `source('warehouse_source', ...)` una tabla cada una. Por ejemplo, `stg_order_items` selecciona columnas, fija los tipos con `cast` y conserva los metadatos de ingesta y calidad. En este paso todavía no se unen tablas ni se calculan métricas.

Los [marts](../dbt/models/marts) usan `ref()` para consultar esas vistas. Antes de contar o sumar, conviene identificar el **grano** del modelo: qué representa una fila.

| Modelo | Una fila por… | Qué permite consultar |
|---|---|---|
| `dim_customer` | Cliente | Atributos del cliente y su ubicación. |
| `dim_product` | Producto | SKU, nombre, categoría y precio del catálogo. |
| `dim_date` | Día entre el primer pedido y el último | Calendario de pedidos, que no necesariamente cubre todas las visitas. |
| `fact_sales` | Línea de pedido | Cantidad e importe de esa línea y estados del pedido y del pago. |
| `fact_inventory` | Producto en inventario | Stock actual y si está en el umbral de reposición o por debajo. |
| `fact_web_events` | Evento | Acción, hora, sesión, producto y cliente cuando está identificado. |
| `fact_web_sessions` | Sesión | Inicio, fin, productos distintos y recuentos de visitas y adiciones al carrito. |

Una sesión con tres visitas y una acción de añadir al carrito ocupa cuatro filas en `fact_web_events` y una en `fact_web_sessions`, con `event_count = 4` y `added_to_cart = true`. Esto no demuestra que se haya pagado el pedido.

## ES — `synthetic_behavior_segment`

`synthetic_behavior_segment` es una etiqueta sintética usada por el generador para simular patrones de clientes. No representa un segmento real de negocio ni un resultado analítico.

Se conserva en `dim_customer` para auditar la simulación. No debe usarse como variable de entrada ni objetivo de un modelo.

## ES — Tests dbt

Los tests validan:

- claves únicas.
- campos no nulos.
- dominios permitidos.
- relaciones entre hechos y dimensiones.
- al menos una fila en cada mart batch.

[`reconcile_order_payments`](../dbt/tests/reconcile_order_payments.sql) verifica en staging que cada pedido tenga líneas y exactamente un pago con importe y estado coherentes. Las [pruebas de relaciones](../dbt/models/marts/schema.yml) comprueban también que los productos y clientes identificados de los eventos existan en las dimensiones.

El test genérico `not_empty` detecta marts batch vacíos que los tests de filas no pueden detectar. No se aplica a los marts web porque una ejecución exclusivamente batch puede no haber cargado todavía eventos.

`reconcile_fact_sales` compara cada `order_item_id` de `stg_order_items` con `fact_sales`. Falla si una línea aceptada desaparece, aparece una línea inesperada o cambia `line_total`. Cada fallo muestra el identificador y los importes de ambas capas, además de sus recuentos y sumas totales. El test de unicidad de `fact_sales` detecta líneas duplicadas. Para inspeccionar los fallos, ejecuta `dbt test --select reconcile_fact_sales --store-failures --profiles-dir .` desde `dbt/`.

`reconcile_fact_web_events` exige que staging y el hecho de eventos contengan los mismos eventos y atributos principales. `web_sessions_one_customer` evita agrupar clientes identificados diferentes bajo una misma sesión.

Estos tests protegen el contrato analítico. La separación de rejected records pertenece a la fase de calidad en Python.

## ES — Límites del modelo

Las dimensiones usan los IDs de origen, sin claves sustitutas ni versiones históricas (SCD tipo 2). El precio del catálogo puede cambiar: para reconstruir una venta, usa el importe de la línea. No hay una capa semántica que aplique automáticamente filtros de estado a todas las consultas. Consulta las [limitaciones](limitations.md) antes de combinar cargas.

---

## EN — What does one sales row represent?

[Order 105](source_model.md) has two products and one €30 payment. [`fact_sales`](../dbt/models/marts/fact_sales.sql) keeps the individual lines, so counting rows is not the same as counting orders.

```sql
SELECT COUNT(*) AS order_lines,
       COUNT(DISTINCT order_id) AS orders,
       SUM(line_total) AS amount
FROM analytics.fact_sales
WHERE order_id = 105;
```

With the example data this returns **2 lines, 1 order and €30**. Your simulation may differ. The model joins each line to its order for the customer, date and status, and to its payment for the method and payment status. It does not repeat the €30 amount on both rows.

`fact_sales` also contains pending, cancelled and refunded orders. For completed and paid sales only, filter on `order_status = 'completed'` and `payment_status = 'paid'`. The fact uses `order_date`; [prior purchase analysis](spark_local.md) reads `payment_date` directly from silver.

## EN — Silver and `warehouse_source`

`silver` is the quality-approved Parquet output. `warehouse_source` is the PostgreSQL schema that exposes those tables to dbt.

```text
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
                              │
                              ▼
warehouse_source.<table>
```

The [batch loader](../src/warehouse/load_silver_to_warehouse.py) replaces rows in the six tables. Rejected records and audit logs stay in the lake, outside the analytical model.

Before starting the transaction, the loader checks that the latest quality run for the `load_date` approved every table. It also verifies each silver file's row count and `quality_run_id`. If the audit is missing, the run failed, or a file belongs to another run, it leaves the warehouse unchanged.

The loader also compares the `ingestion_id` in silver with the current bronze partition. If bronze has been ingested again for the same date, quality validation must be rerun before loading. An empty silver file cannot prove this lineage and is not loaded into the warehouse.

The refresh preserves the `warehouse_source` tables: it writes isolated loading tables first and then replaces their rows in one transaction. Staging views therefore remain available throughout the refresh. Existing marts may still show the previous load until `make dbt-run` runs; follow every load with `make dbt-test` as well.

### Streaming events

Event loading follows a different contract: it validates audit for the selected `event_date` and `run_id`, compares silver with the current bronze ingestion and appends rows to `warehouse_source.web_events`. `event_id` is the primary key and conflicts are skipped, so rerunning a load leaves the same final state. Rejected data and the bad-data demo are not loaded automatically.

## EN — From source tables to marts

Each of the seven [staging views](../dbt/models/staging) reads one table with `source('warehouse_source', ...)`. For example, `stg_order_items` selects columns, sets types with `cast` and keeps ingestion and quality metadata. There are no joins or metric calculations at this stage.

The [marts](../dbt/models/marts) use `ref()` to query those views. Before counting or summing, check the model's **grain**: what one row represents.

| Model | One row per… | What you can query |
|---|---|---|
| `dim_customer` | Customer | Customer attributes and location. |
| `dim_product` | Product | SKU, name, category and catalog price. |
| `dim_date` | Day from the first order to the last | Order calendar, which may not cover all visits. |
| `fact_sales` | Order line | Quantity and amount for that line, plus order and payment statuses. |
| `fact_inventory` | Product in inventory | Current stock and whether it is at or below the reorder level. |
| `fact_web_events` | Event | Action, time, session, product and customer if identified. |
| `fact_web_sessions` | Session | Start, end, distinct products and counts of views and cart additions. |

A session with three views and one cart addition produces four rows in `fact_web_events` and one in `fact_web_sessions`, with `event_count = 4` and `added_to_cart = true`. This does not establish that an order was paid for.

## EN — `synthetic_behavior_segment`

This label controls the behavior simulated by the generator. It is available in `dim_customer` for auditing the simulation, not as a business segment, a model feature or a target.

## EN — dbt tests

Tests validate:

- unique keys.
- non-null fields.
- accepted domains.
- relationships between facts and dimensions.
- at least one row in every batch mart.

[`reconcile_order_payments`](../dbt/tests/reconcile_order_payments.sql) checks that each staging order has lines and exactly one payment with the expected amount and status. [Relationship tests](../dbt/models/marts/schema.yml) also check that event products and identified customers exist in the dimensions.

The generic `not_empty` test catches empty batch marts that row-level tests cannot detect. It is not applied to web marts because a batch-only run may not have loaded events yet.

`reconcile_fact_sales` compares every `order_item_id` in `stg_order_items` with `fact_sales`. It fails when an accepted item is missing, an unexpected item appears, or `line_total` changes. Each failure shows the item ID and amounts from both layers, plus their total row counts and amounts. The `fact_sales` uniqueness test catches duplicate items. Run `dbt test --select reconcile_fact_sales --store-failures --profiles-dir .` from `dbt/` to inspect the failures.

`reconcile_fact_web_events` requires staging and the event fact to contain the same events and core attributes. `web_sessions_one_customer` prevents different identified customers from being grouped under one session.

These tests protect the analytical contract. Rejected-record separation belongs to the Python quality layer.

## EN — Model limits

Dimensions use source IDs without surrogate keys or historical versions (type 2 SCD). Catalog prices may change: use the line amount to reconstruct a sale. There is no semantic layer that automatically applies status filters to every query. Check the [limitations](limitations.md) before combining loads.
