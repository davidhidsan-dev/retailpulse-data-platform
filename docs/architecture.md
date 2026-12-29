# Architecture / Arquitectura

**ES** · Una compra deja un pedido y un pago en PostgreSQL. Si el cliente vuelve a consultar el producto, esa visita llega por Kafka. ¿Dónde se encuentran esos dos datos? Hay dos opciones: las tablas del warehouse para consultar con SQL y los archivos silver para el análisis con Spark.

**EN** · A purchase creates an order and a payment in PostgreSQL. If the customer visits the product page again, that visit arrives through Kafka. There are two places to bring the records together: the warehouse tables for SQL queries and the silver files for Spark analysis.

```mermaid
flowchart TD
    source[(PostgreSQL: public)] --> ingest[Python ingestion]
    ingest --> csv[Raw CSV]
    ingest --> bronze[Batch bronze]
    bronze --> quality[Batch quality]
    quality --> silver[Batch silver]
    quality --> diag[Rejected + audit]

    source -->|Customer and product IDs| producer[Web event producer]
    producer --> kafka[(Kafka: 3 brokers)]
    kafka --> consumer[Python consumer]
    consumer -->|Unreadable message| dlq[Kafka DLQ]
    consumer --> raw[Raw JSONL]
    raw --> eb[Event bronze]
    eb --> eq[Event quality]
    eq --> ed[Event rejected + audit]
    eq --> es[Event silver]

    silver -->|Replace| batch[(warehouse_source: 6 tables)]
    es -->|Append| events[(warehouse_source.web_events)]
    batch --> staging[dbt staging views]
    events --> staging
    staging --> marts[dbt marts]
    silver --> spark["Local PySpark or Spark Standalone"]
    es --> spark
    spark --> summary[Purchase activity Parquet]
    spark -->|Optional MERGE| gold[(Gold: Delta Lake)]

    dag[Airflow: batch DAG] -.-> source
    dag -.-> ingest
    dag -.-> quality
    dag -.-> batch
    dag -.-> staging
    dag -.-> marts
```

## ES — Dos recorridos hasta silver

Las flechas continuas indican el recorrido de los datos. Las discontinuas muestran las tareas que coordina [Airflow](orchestration.md). El DAG genera la tienda, procesa el batch y ejecuta dbt. No produce ni consume eventos y tampoco lanza Spark.

### El pedido

El [pedido 105](source_model.md) tiene dos líneas y un pago. Si la tienda cambia mientras leemos las tablas, podríamos ver un pedido sin su pago. La [ingesta](ingestion.md) lee las seis tablas dentro de una misma transacción para obtener una imagen coherente de clientes, productos, inventario, pedidos, líneas y pagos.

Con cada tabla en memoria, Python escribe dos archivos: un CSV **raw** para inspeccionar la extracción y un Parquet **bronze** con los metadatos de ingesta. No vuelve a leer el CSV. La fecha `load_date` identifica la partición; el `ingestion_id` común permite detectar archivos de intentos distintos.

### La visita

El productor toma identificadores de clientes y productos de la tienda. Cada sesión pertenece a un cliente o es anónima. Con `session_id` como clave, sus eventos van a la misma partición mientras se mantenga el número de particiones.

En el [clúster Kafka](streaming.md), los consumidores de un grupo se reparten las tres particiones. Cada consumo guarda mensajes y metadatos en **raw JSONL**. Aquí sí se lee raw para crear bronze: se separan los campos del evento y se escribe un Parquet por fecha de evento y `run_id`.

### Qué llega al análisis

| Caso | Destino | Motivo |
|---|---|---|
| Mensaje sin una fecha interpretable | Cola de mensajes no procesables (DLQ) | El consumidor no puede elegir la partición raw. |
| Evento con fecha válida y producto negativo | `rejected` | Se puede guardar, pero incumple una regla de calidad. |
| Pedido completo con líneas y pago coherentes | `silver` | Supera los controles de filas y de pedido. |

Las [validaciones](data_quality.md) guardan los motivos en `rejection_reason` y los recuentos en auditoría, por tabla o lote. La auditoría permite comprobar qué ejecución aprobó los archivos antes de utilizarlos.

## ES — Dos usos de silver

- **[PostgreSQL y dbt](warehouse_model.md).** La carga reemplaza las seis tablas batch de `warehouse_source` y añade los eventos nuevos por `event_id`. Las vistas de staging fijan los tipos. Los marts permiten consultar líneas de venta, stock, eventos y sesiones junto con las dimensiones de cliente, producto y fecha.
- **PySpark.** Lee una carga batch y los lotes de eventos elegidos directamente desde silver. Si el cliente 7 pagó el libro 42 antes de volver a verlo, esa visita cuenta una vez como actividad posterior a la compra. El resumen por día UTC, categoría, acción e historial se guarda en `data/analytics/purchase_activity/`.

La misma consulta se puede ejecutar de dos formas. En [modo local](spark_local.md), Spark usa dos hilos de un mismo proceso. Con [Spark Standalone](spark_standalone.md), reparte las tareas entre varios workers en Docker. Ambos modos leen los mismos archivos y generan el mismo resumen.

### Gold: un informe con historial

El comando original genera un Parquet por selección. La [salida opcional en Delta Lake](delta_lake.md) publica el mismo cálculo como una tabla Gold por fecha batch. Si llega otro lote, se recalcula el informe completo y se actualizan los grupos en una sola transacción. Bronze y Silver siguen en Parquet: los controles de calidad y los lectores actuales no cambian.

---

## EN — Two paths to silver

Solid arrows show data flow. Dotted arrows show what [Airflow](orchestration.md) coordinates. The DAG generates the store data, processes the batch and runs dbt. It does not produce or consume events or start Spark.

### The order

[Order 105](source_model.md) has two lines and one payment. If the store changes while we read the tables, we could see an order without its payment. [Ingestion](ingestion.md) reads all six tables in one transaction for a consistent view of customers, products, inventory, orders, order items and payments.

From each in-memory table, Python writes two files: a **raw** CSV for inspection and a **bronze** Parquet file with ingestion metadata. It does not read the CSV back. The `load_date` identifies the partition; the shared `ingestion_id` reveals files from different attempts.

### The visit

The producer uses customer and product IDs from the store. Each session belongs to one customer or is anonymous. Using `session_id` as the key keeps its events in the same partition as long as the partition count stays the same.

In the [Kafka cluster](streaming.md), consumers in a group share the three partitions. Each run stores messages and metadata in **raw JSONL**. This time bronze reads raw: it flattens the event fields and writes one Parquet file per event date and `run_id`.

### What reaches the analysis

| Case | Destination | Why |
|---|---|---|
| Message without a usable date | Dead letter queue (DLQ) | The consumer cannot choose a raw partition. |
| Event with a valid date and negative product ID | `rejected` | It can be stored but fails a quality rule. |
| Complete order with consistent lines and payment | `silver` | It passes both row and order checks. |

[Quality checks](data_quality.md) store reasons in `rejection_reason` and record counts in the audit files by table or run. The audit identifies the validation that approved the files before they are used.

## EN — Two uses of silver

- **[PostgreSQL and dbt](warehouse_model.md).** The loader replaces the six batch tables in `warehouse_source` and appends new events by `event_id`. Staging views define the types. The marts expose sales lines, stock, events and sessions alongside customer, product and date dimensions.
- **PySpark.** It reads one batch snapshot and the selected event runs directly from silver. If customer 7 paid for book 42 before viewing it again, that visit counts once as activity after purchase. The summary by UTC day, category, action and purchase history goes to `data/analytics/purchase_activity/`.

The same query can run in two ways. In [local mode](spark_local.md), Spark uses two threads in one process. With [Spark Standalone](spark_standalone.md), it splits the work across multiple workers in Docker. Both modes read the same files and produce the same summary.

### Gold: a report with history

The original command writes one Parquet file per selection. The [optional Delta Lake output](delta_lake.md) publishes the same calculation as one Gold table per batch date. When another run arrives, Spark recomputes the full report and updates the groups in one transaction. Bronze and Silver stay in Parquet, so existing quality checks and readers keep working.
