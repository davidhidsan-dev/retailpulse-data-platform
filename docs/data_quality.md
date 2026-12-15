# Data Quality / Calidad de Datos

## ES — ¿Qué ocurre si falla una línea del pedido?

El [pedido 105](source_model.md) contiene dos líneas de 20 € y 10 € y un pago de 30 €. Si la segunda línea apunta a un producto inexistente, eliminar solo esa línea dejaría una venta de 20 € con un pago de 30 €.

[La validación batch](../src/quality/validate_bronze.py) descarta el pedido completo del análisis. Acaban en `rejected` la cabecera, las dos líneas y el pago: **cuatro filas en tres tablas**. La línea incorrecta conserva el motivo inicial y el del rechazo del pedido. El cliente y el producto válido no se rechazan por este error.

## ES — Antes de validar filas: ¿es la misma extracción?

Bronze se conserva intacta. Cada tabla debe incluir `ingestion_id`, `ingested_at`, `source_system` y `source_table`. En las tablas no vacías se exige una fecha de ingesta válida, sistema `postgres`, nombre de tabla correcto y un único identificador de ingesta de texto no vacío, común a todas. Si la procedencia no es fiable, se bloquea la publicación completa, no solo una fila.

Los errores de contenido sí se atribuyen a registros concretos. Los [controles de tipos](../src/quality/rules.py) exigen IDs enteros entre `1` y `2147483647` (PostgreSQL `INTEGER` positivo). Se rechazan `"01"`, `"1.0"`, el decimal `1.0` y los booleanos. Los códigos como `sku` conservan su formato textual. Las fechas no admiten números arbitrarios interpretados como marcas de tiempo.

## ES — Reglas por tabla

| Tabla | Controles principales |
|---|---|
| `customers` | `customer_id` entero positivo, presente y único; nombre, apellido y ciudad presentes; email presente, válido y único; país no vacío; fecha válida; segmento sintético permitido. |
| `products` | `product_id` entero positivo, presente y único; `sku` presente y único; SKU, nombre y categoría no vacíos; fecha válida; precio positivo y finito. |
| `inventory` | `product_id` entero positivo, presente y único; stock y umbral de reposición enteros, no negativos y finitos; fecha de actualización válida. |
| `orders` | `order_id` y `customer_id` enteros positivos y presentes; `order_id` único; fecha válida; país no vacío; estado permitido. |
| `order_items` | IDs enteros positivos y presentes; `order_item_id` único; cantidad entera positiva; precio positivo y finito; total de línea consistente y finito. |
| `payments` | `payment_id` y `order_id` enteros positivos y presentes; `payment_id` único; un pago por pedido; método y estado permitidos; importe no negativo y finito; fecha válida; importe y estado coherentes con el pedido. |

## ES — Validaciones referenciales

Una clave foránea conecta una fila con otra tabla. Por ejemplo, cada `customer_id` de `orders` debe identificar a un cliente aceptado. Se comprueban estas relaciones:

- `orders.customer_id` contra `customers.customer_id`.
- `inventory.product_id` contra `products.product_id`.
- `order_items.order_id` contra `orders.order_id`.
- `order_items.product_id` contra `products.product_id`.
- `payments.order_id` contra `orders.order_id`.

Las referencias se comparan contra las filas padre aceptadas para silver, en orden de dependencias. Si una fila padre se rechaza, las hijas que la referencian también se rechazan.

## ES — Coherencia completa del pedido

`orders`, `order_items` y `payments` se publican como una unidad. Cada pedido debe tener al menos una línea válida y exactamente un pago válido. El importe del pago debe coincidir con la suma de `line_total`, y los estados deben respetar `completed → paid`, `cancelled → failed`, `refunded → refunded` y `pending → pending`.

Si una línea o el pago se rechazan, la cabecera, todas las líneas y el pago de ese pedido se trasladan a rejected. Los productos y clientes válidos no se rechazan por esta cascada. Así, silver nunca contiene un pedido parcial que pueda infravalorar `fact_sales`.

La API de validación exige seleccionar juntas las tres tablas del pedido. Una selección parcial se detiene antes de leer o publicar archivos para impedir que se omita esta política.

## ES — Salidas

Silver:

```text
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
```

Rejected:

```text
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
```

Audit:

```text
data/audit/quality_runs.parquet
```

## ES — Columnas técnicas

Silver añade:

- `quality_run_id`
- `quality_checked_at`

Rejected añade además:

- `rejection_reason`

Si una fila incumple varias reglas, los motivos se concatenan con `; `.

## ES — ¿Se publica silver?

Tras aplicar la regla de pedido completo, se revisan **todas** las tablas antes de escribir silver. La [auditoría](data_dictionary.md) registra el resultado por tabla y ejecución. La tasa de rechazo es `rejected_rows / input_rows` (0 si no hay entradas).

| Ejemplo en una tabla batch | Estado con los límites por defecto | Consecuencia |
|---|---|---|
| 100 válidas, 0 rechazadas | `passed` | La tabla supera los controles. |
| 90 válidas, 10 rechazadas | `warning` | Se acepta exactamente el 10 %. Solo pasan las 90 válidas si las demás tablas también superan los controles. |
| 89 válidas, 11 rechazadas | `failed` | Se supera el límite y se bloquea toda la publicación. |
| Ninguna válida, incluso con bronze vacía | `failed` | La tabla sin datos válidos bloquea la carga. |

Si falla un control de publicación, se registra la tabla que lo bloqueó y se conservan sus rechazos para diagnóstico. Puede quedar un silver anterior: el warehouse y Spark comprueban la última auditoría, no solo la existencia del archivo.

`--max-rejection-rate` admite valores entre 0 y 1. Cambiarlo implica decidir cuánta pérdida se acepta. La demo usa `--allow-empty --max-rejection-rate 1` porque puede invalidar la única fila de una tabla pequeña. No desactiva las reglas por registro.

## ES — Ejecución

```bash
make quality
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
```

## ES — Modo demo

Cero rechazos es un resultado normal: los datos sintéticos cumplen las reglas. Para comprobar cómo se detectan los errores sin alterar la fuente, elige una fecha con las seis tablas bronze y reserva la partición de destino (por defecto, `2099-01-01`) para la demo.

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD
```

La demo copia una partición bronze existente y altera de forma determinista una fila por tabla.
El rechazo en cascada puede producir más de una fila rechazada por tabla.

Anomalías demo:

| Tabla | Anomalía |
|---|---|
| `customers` | email inválido |
| `products` | precio negativo |
| `inventory` | stock negativo |
| `orders` | `customer_id` que no existe en `customers` |
| `order_items` | total de línea inconsistente |
| `payments` | estado de pago no permitido |

## ES — Qué cambia para los eventos Kafka

[Calidad de eventos](../src/streaming/validate_web_events.py) valida juntos los archivos seleccionados de una fecha y separa los resultados por `run_id`. Comprueba UUID, fechas UTC, fecha de la partición, tipo de evento, IDs y correspondencia entre `session_id` y `kafka_key`. Un `event_id` repetido en esa selección invalida todas sus copias. La posición (topic, partición, offset) debe ser única **dentro de cada lote**.

Un evento legible con `product_id=-5` llega a `rejected`, no a la [DLQ](streaming.md). Calidad valida el tipo y el rango del ID. Comprobar si existe en una carga concreta corresponde a [Spark](spark_local.md) o a las pruebas de relaciones de [dbt](warehouse_model.md).

No se aplica el límite batch del 10 %. Un archivo bronze no vacío con todos sus eventos rechazados puede producir un silver vacío y estado `warning`. La auditoría por archivo queda en `data/audit/streaming_quality_runs.parquet`.

**Demo:** `make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=ID_ORIGEN` requiere al menos cinco filas. Con seis eventos válidos de partida, la copia en `data/demo/` produce **una fila válida y cinco rechazadas**: un tipo desconocido, un producto negativo, una fecha de otro día y dos filas que comparten posición. No se altera el lote original. Los rechazos de ambos flujos se conservan para diagnóstico, fuera del análisis.

## ES — Qué no mide la validación

Una carga con cero rechazos cumple las reglas, aunque llegue tarde. La auditoría local no envía alertas ni evalúa plazos de entrega (SLA). Para recuperar una fila rechazada hay que corregir la causa y [reprocesar los datos](idempotency.md).

---

## EN — What if one order line fails?

[Order 105](source_model.md) contains €20 and €10 lines and a €30 payment. If the second line references an unknown product, removing just that line would leave a €20 sale against a €30 payment.

[Batch validation](../src/quality/validate_bronze.py) excludes the whole order from analysis. The header, both lines and the payment go to `rejected`: **four rows across three tables**. The invalid line retains its original reason and the reason for rejecting the order. The customer and valid product are unaffected.

## EN — Before checking rows: is this one extraction?

Bronze remains unchanged. Each table needs `ingestion_id`, `ingested_at`, `source_system` and `source_table`. Nonempty tables must have a valid ingestion timestamp, system `postgres`, the correct table name and one nonempty text ingestion ID shared across tables. Unreliable provenance blocks the entire publication rather than a single row.

Content errors apply to individual records. [Type checks](../src/quality/rules.py) require integer IDs from `1` to `2147483647` (positive PostgreSQL `INTEGER`). Text such as `"01"` or `"1.0"`, the floating-point value `1.0` and booleans are rejected. Codes such as `sku` retain their text format. Arbitrary numbers are not interpreted as dates.

## EN — Rules by table

| Table | Main checks |
|---|---|
| `customers` | Positive integer, present and unique `customer_id`; first name, last name and city present; email present, valid and unique; non-blank country; valid date; allowed synthetic segment. |
| `products` | Positive integer, present and unique `product_id`; present and unique `sku`; non-blank SKU, name and category; valid date; positive finite price. |
| `inventory` | Positive integer, present and unique `product_id`; finite, non-negative integer stock and reorder level; valid update date. |
| `orders` | Positive integer, present `order_id` and `customer_id`; unique `order_id`; valid date; non-blank country; accepted status. |
| `order_items` | Positive integer, present IDs; unique `order_item_id`; positive integer quantity; positive finite price; consistent finite line total. |
| `payments` | Positive integer, present `payment_id` and `order_id`; unique `payment_id`; one payment per order; accepted method and status; finite non-negative amount; valid date; amount and status consistent with the order. |

## EN — Referential checks

A foreign key links a row to another table. For example, each `customer_id` in `orders` must identify an accepted customer. The following relationships are checked:

- `orders.customer_id` against `customers.customer_id`.
- `inventory.product_id` against `products.product_id`.
- `order_items.order_id` against `orders.order_id`.
- `order_items.product_id` against `products.product_id`.
- `payments.order_id` against `orders.order_id`.

References are checked against parent rows accepted for silver, in dependency order. When a parent row is rejected, child rows that reference it are rejected too.

## EN — Complete order consistency

`orders`, `order_items` and `payments` are published as one unit. Every order must have at least one valid item and exactly one valid payment. The payment amount must equal the sum of `line_total`, and statuses must follow `completed → paid`, `cancelled → failed`, `refunded → refunded` and `pending → pending`.

If an item or payment is rejected, the order header, all its items and its payment are moved to rejected. Valid products and customers are not rejected by this cascade. This prevents silver from containing a partial order that could understate `fact_sales`.

The validation API requires all three order tables to be selected together. A partial selection stops before reading or publishing files so this policy cannot be bypassed.

## EN — Outputs

Silver:

```text
data/silver/postgres/<table>/load_date=YYYY-MM-DD/<table>.parquet
```

Rejected:

```text
data/rejected/postgres/<table>/load_date=YYYY-MM-DD/<table>_rejected.parquet
```

Audit:

```text
data/audit/quality_runs.parquet
```

## EN — Technical columns

Silver adds:

- `quality_run_id`
- `quality_checked_at`

Rejected also adds:

- `rejection_reason`

If a row fails several rules, reasons are joined with `; `.

## EN — Can silver be published?

After applying the complete-order rule, the validator checks **all** tables before writing silver. The [audit](data_dictionary.md) records the outcome per table and run. The rejection rate is `rejected_rows / input_rows` (0 for empty input).

| Example for one batch table | Default status | Consequence |
|---|---|---|
| 100 valid, 0 rejected | `passed` | The table passes. |
| 90 valid, 10 rejected | `warning` | Exactly 10% is allowed. Only the 90 valid rows pass if the other tables also meet their checks. |
| 89 valid, 11 rejected | `failed` | The rate exceeds the limit, blocking the entire publication. |
| No valid rows, even with empty bronze | `failed` | The table with no valid rows blocks the load. |

If a publication check fails, the audit identifies the blocking table and its rejects remain available for diagnosis. Earlier silver files may still exist: the warehouse loader and Spark check the latest audit, not just file existence.

`--max-rejection-rate` accepts values from 0 to 1. Changing it means deciding how much data loss is acceptable. The demo uses `--allow-empty --max-rejection-rate 1` because it may invalidate a small table's only row. Row-level rules still apply.

## EN — Execution

```bash
make quality
python -m src.quality.validate_bronze --load-date YYYY-MM-DD
```

## EN — Demo mode

Zero rejects is normal: the generated data passed the rules. To test failures without changing the source, choose a date with all six bronze tables and reserve the target partition (default `2099-01-01`) for the demo.

```bash
make quality-demo SOURCE_LOAD_DATE=YYYY-MM-DD
```

The demo copies an existing bronze partition and deterministically modifies one row per table.
Cascading rejection can produce more than one rejected row per table.

Demo anomalies:

| Table | Anomaly |
|---|---|
| `customers` | invalid email |
| `products` | negative price |
| `inventory` | negative stock |
| `orders` | nonexistent customer FK |
| `order_items` | inconsistent line total |
| `payments` | unsupported payment status |

## EN — How Kafka event checks differ

[Event quality](../src/streaming/validate_web_events.py) validates selected files for one date together and splits results by `run_id`. It checks UUIDs, UTC timestamps, partition date, event type, IDs and agreement between `session_id` and `kafka_key`. Duplicate `event_id` values invalidate all copies in that selection. A Kafka position (topic, partition, offset) must be unique **within each run**.

A readable event with `product_id=-5` goes to `rejected`, not the [DLQ](streaming.md). Quality checks the ID's type and range. [Spark](spark_local.md) or [dbt relationship tests](warehouse_model.md) check whether the ID exists in a specific dataset.

The 10% batch limit does not apply. If all rows in a nonempty bronze file fail, quality can produce an empty silver file with status `warning`. File-level audits go to `data/audit/streaming_quality_runs.parquet`.

**Demo:** `make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=SOURCE_ID` requires at least five rows. Starting from six valid events, the copy under `data/demo/` yields **one valid row and five rejects**: an unknown type, a negative product ID, a date on another day and two records sharing a position. The original run is unchanged. Both pipelines keep rejects for diagnosis, outside the analysis.

## EN — What validation does not measure

A load with zero rejected rows meets the rules even if it arrives late. The local audit does not send alerts or check delivery deadlines (SLAs). Recovering a rejected row requires correcting the cause and [reprocessing the data](idempotency.md).
