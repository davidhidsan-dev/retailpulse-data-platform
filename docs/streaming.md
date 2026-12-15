# Streaming with Kafka / Streaming con Kafka

## ES — Cómo seguir una sesión y reanudar el consumo

Un cliente consulta un libro y después lo añade al carrito. Para reconstruir la sesión hay que conservar las dos acciones y su orden, aunque el proceso que las guarda en el lake esté detenido cuando se publican.

El [productor](../src/streaming/produce_web_events.py) obtiene IDs de clientes y productos de PostgreSQL, genera un lote de eventos JSON en UTF-8 y los publica en un **topic**, el canal `retailpulse.web_events`. El [consumidor](../src/streaming/consume_web_events.py) puede leerlos más tarde mientras Kafka los conserve. No hay un servicio de consumo permanente.

| Ejemplo dentro del topic | Partición | Offset | Clave (`session_id`) |
|---|---:|---:|---|
| Vista del libro | 0 | 17 | A |
| Vista de otro visitante | 1 | 17 | B |
| Añadir el libro al carrito | 0 | 18 | A |

Una **partición** es una secuencia ordenada de mensajes. El **offset** es la posición dentro de esa secuencia: el 17 de la partición 0 y el 17 de la 1 son mensajes diferentes. Con la misma clave y un número estable de particiones, los eventos de A se envían a la misma partición. No existe un orden global entre A y B.

El grupo guarda la siguiente posición por partición. En este ejemplo, después de procesar los tres mensajes debe reanudar en 19 y 18, respectivamente. El offset identifica una entrega dentro de una partición del topic; `event_id` identifica la acción, incluso si se vuelve a publicar en otra posición.

### Mensajes no procesables y confirmación de offsets

El consumidor envía a `retailpulse.web_events.dlq` (*dead letter queue*) los mensajes que no puede almacenar en raw: valores nulos, claves o valores con codificación UTF-8 inválida, JSON malformado o que no representa un objeto, y eventos sin un `occurred_at` válido con zona horaria. Este último campo determina la partición de raw por fecha UTC. Las reglas de negocio se aplican después: por ejemplo, un evento legible con `product_id=-5` se guarda en raw y pasa a rejected durante la validación de calidad.

El consumidor confirma el siguiente offset de cada partición solo después de sincronizar y cerrar los archivos raw y de recibir la confirmación de Kafka para cada envío a la DLQ (`acks=all`). Si falla la escritura o la publicación, el lote queda sin confirmar. Al reanudar el consumo pueden aparecer duplicados si algún mensaje ya llegó a su destino (*at-least-once*). Un lote compuesto solo por mensajes no procesables puede completarse sin crear archivos raw.

Por ejemplo, si el proceso se detiene después de guardar el offset 18 y antes de confirmar el 19, puede volver a escribir el 18. El límite `--count` incluye raw y DLQ: con 19 mensajes válidos y uno ilegible, el resumen esperado es `raw=19; dlq=1`. Si vence la espera antes de reunir el número solicitado, el modo normal falla antes de guardar o confirmar. La demo de grupos admite lotes parciales.

La DLQ conserva la clave y el valor originales, incluidos los nulos. Las cabeceras `source_topic`, `source_partition` y `source_offset` identifican el registro de origen; `source_timestamp_ms` conserva su timestamp de Kafka y `error_reason` describe el motivo del envío.

El consumidor crea la DLQ cuando la necesita. La configuración local usa tres particiones, factor de replicación 3 y `cleanup.policy=delete`: los mensajes están sujetos a retención, pero no a compactación por clave. Para una prueba de failover, la DLQ debe existir antes de detener un broker.

La prueba de integración utiliza topics y grupos aislados. Con los tres brokers activos y `RUN_KAFKA_INTEGRATION=1`, se ejecuta con `python -m pytest -q tests/integration/test_kafka_dlq.py`.

## ES — Evento, raw y bronze

Cada payload contiene:

- `event_id`
- `event_type`
- `occurred_at` en UTC
- `session_id`
- `customer_id`, que puede ser nulo
- `product_id`

El generador parte de una fecha UTC fija para que una misma combinación de `count` y `seed` reproduzca también los timestamps, no solo el resto de campos.

Los eventos solo referencian `customer_id` y `product_id` existentes en la fuente PostgreSQL. Un `customer_id` nulo representa navegación anónima. Cada sesión aparece al menos una vez en el lote y conserva el mismo cliente —o permanece anónima— en todos sus eventos. El `session_id` incluye la seed de la simulación para que dos lotes generados con seeds distintas no reutilicen la misma sesión.

### Fechas del flujo

El proyecto distingue tres tiempos diferentes:

- `occurred_at` representa cuándo ocurrió el evento en el tiempo simulado del negocio. Actualmente parte de `2026-01-01`, la misma fecha de referencia que usa el generador relacional, por lo que clientes y productos ya existen cuando son referenciados.
- El `timestamp` de Kafka usa el modo predeterminado `CreateTime`: representa el timestamp asignado al record por el producer al publicarlo. No es la hora de escritura del broker; para eso Kafka tendría que usar `LogAppendTime`.
- `load_date` pertenece al pipeline batch y identifica la carga de PostgreSQL elegida; no es la fecha de creación de sus registros ni tiene que coincidir con `event_date`.

La partición raw `event_date=YYYY-MM-DD` se obtiene de `occurred_at`. Por tanto, ejecutar hoy eventos con `occurred_at=2026-01-01` representa un replay histórico reproducible, no una simulación estrictamente en tiempo real.

Los mensajes se escriben en:

```text
data/raw/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.jsonl
```

Cada línea usa un sobre con dos objetos:

```json
{
  "kafka": {
    "topic": "retailpulse.web_events",
    "partition": 0,
    "offset": 17,
    "timestamp": "2026-10-27T12:00:00Z",
    "key": "session-seed-42-000001"
  },
  "payload": {
    "event_id": "4791aa9e-585f-478b-b51d-c8375f390fc8",
    "event_type": "product_view",
    "occurred_at": "2026-01-01T00:00:00Z",
    "session_id": "session-seed-42-000001",
    "customer_id": null,
    "product_id": 10
  }
}
```

El sobre mantiene el payload de negocio separado de los metadatos de transporte. El nombre contiene un `run_id` único y la escritura usa creación exclusiva para no sobrescribir silenciosamente una ejecución anterior.

La conversión a bronze lee esos sobres, aplana el payload y los metadatos Kafka en columnas y escribe Parquet:

```text
data/bronze/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.parquet
```

Cada fichero raw se corresponde con un fichero bronze del mismo `run_id`. Además de las columnas del evento, bronze conserva `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp` y `kafka_key`, y añade `ingestion_id`, `ingested_at`, `source_system`, `source_table` y `source_file`. Los cuatro campos enteros conservan también un `*_raw_value` con su escalar JSON original. Así `true`, `1.0`, `"01"` o `"bad-id"` llegan a calidad sin convertirse silenciosamente ni bloquear Parquet. Esta transformación es estructural: todavía no aprueba ni rechaza eventos por reglas de negocio.

## ES — Calidad y publicación de eventos

La validación procesa conjuntamente los ficheros bronze seleccionados para poder detectar duplicados incluso entre `run_id` diferentes. Comprueba:

- `event_id` obligatorio, UUID y único;
- `event_type` dentro del dominio permitido;
- `occurred_at` UTC y coherente con la partición `event_date`;
- IDs enteros positivos, permitiendo `customer_id` nulo;
- `kafka_key` igual a `session_id`;
- topic esperado, partición y offset no negativos;
- unicidad de `(kafka_topic, kafka_partition, kafka_offset)` dentro de cada `run_id`;
- procedencia técnica de cada fichero bronze.

Las filas válidas e inválidas se escriben por separado conservando el mismo `run_id`:

```text
data/silver/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.parquet
data/rejected/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>_rejected.parquet
data/audit/streaming_quality_runs.parquet
```

Silver añade `quality_run_id` y `quality_checked_at` y publica los enteros ya normalizados. Calidad valida una sola vez el tipo y rango de cada `*_raw_value` y reconstruye desde esos valores las columnas enteras. Las columnas `*_raw_value` se conservan únicamente en bronze y rejected para diagnóstico. Rejected añade además `rejection_reason`. La auditoría registra conteos y estado por fichero; un contrato técnico bronze inválido bloquea la publicación de ese fichero y queda registrado como `failed`.

## ES — Warehouse y dbt

`load_streaming_silver_to_warehouse` exige la última auditoría aprobada, comprueba `quality_run_id`, conteos e `ingestion_id`, y añade únicamente silver a `warehouse_source.web_events`. La tabla conserva ejecuciones anteriores; `event_id` es la clave primaria y `ON CONFLICT DO NOTHING` hace idempotente la recarga del mismo evento.

dbt expone `stg_web_events` y construye:

- `fact_web_events`: una fila por `event_id`;
- `fact_web_sessions`: una fila por `session_id`, con conteos de vistas, carritos y productos distintos.

Los tests comprueban claves, dominios, relaciones con clientes/productos, reconciliación staging-fact y un único cliente identificado por sesión.

### Demo controlada de rejected

Una ejecución normal puede producir cero rechazados. Para enseñar el circuito de calidad sin contaminar el lote normal, la demo copia un bronze existente al lake aislado `data/demo`, crea allí su raw correspondiente e introduce cuatro anomalías que afectan a cinco filas: `event_type` inválido, `product_id` negativo, fecha fuera de la partición y una posición Kafka duplicada que afecta a dos filas.

```bash
make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=<source_run_id>
```

Si la partición normal solo contiene un bronze, `EVENT_RUN_ID` se puede omitir. La demo usa `quality-demo` como `run_id`, necesita al menos cinco filas y reemplaza únicamente sus propios archivos al repetirse. Sus salidas raw, bronze, silver, rejected y audit permanecen bajo `data/demo`, por lo que una validación normal sin `run_id` no puede descubrirlas. Es material de demostración y no debe utilizarse como fuente normal.

## ES — Ejecución local

La configuración del host vive en `.env`:

```dotenv
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094
KAFKA_TOPIC_WEB_EVENTS=retailpulse.web_events
KAFKA_TOPIC_PARTITIONS=3
KAFKA_TOPIC_REPLICATION_FACTOR=3
```

Dentro de la red Docker los brokers se anuncian como `kafka-1:19092`, `kafka-2:19092` y `kafka-3:19092`. El topic replica cada partición en los tres brokers y exige al menos dos réplicas sincronizadas para las escrituras con `acks="all"`.

### Primer lote: 20 eventos

Completa el [batch del runbook](runbook.md) hasta `make load-warehouse`. El productor necesita la tienda poblada y dbt necesita las seis tablas batch. Si ya están preparadas, no vuelvas a generar la tienda.

Cada contenedor actúa como broker (almacena mensajes) y controlador KRaft (participa en la gestión del clúster). El productor crea el topic o amplía sus particiones; no las reduce ni cambia la replicación de uno existente.

```bash
make kafka-up
make kafka-ps
```

Espera a que los tres brokers estén `healthy`. Para la primera prueba usa un topic vacío:

```bash
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20
```

Resultado esperado: `raw=20; dlq=0`. Sustituye `<run_id>` por el identificador que aparece en `web_events_<run_id>.jsonl`.

```bash
make bronze-events EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
make kafka-down
```

También puedes usar Python **en lugar de** Make. Sin `--run-id`, la conversión y la validación procesan la fecha completa. Para cargar el warehouse debes elegir un solo lote si hay varios:

```bash
python -m src.streaming.produce_web_events --count 20 --seed 42
python -m src.streaming.consume_web_events --count 20
python -m src.streaming.raw_to_bronze --event-date 2026-01-01
python -m src.streaming.validate_web_events --event-date 2026-01-01
python -m src.warehouse.load_streaming_silver_to_warehouse --event-date 2026-01-01 --run-id <run_id>
```

`--run-id` permite convertir un único fichero raw. Si se omite, se procesan todos los ficheros de la partición. El consumer muestra este identificador en el nombre `web_events_<run_id>.jsonl`. Reprocesar significa reutilizar ese `run_id` en raw, bronze, calidad y warehouse sin volver a producir ni consumir el lote.

Un lote nuevo sí se publica y consume de nuevo, usando una `EVENT_SEED` que no se haya utilizado antes. No se debe reutilizar una seed cambiando `EVENT_COUNT`: la cantidad modifica la secuencia de generación y podría asociar un `event_id` anterior a otro contenido. Repetir la conversión de un `run_id` existente mantiene su misma ruta bronze.

### Demo de consumer group

Tres consumers con el mismo `group-id` se reparten las tres particiones. Cada instancia usa un `consumer-id` distinto para poder identificarla. `--allow-partial` permite que cada consumer termine al vencer el tiempo de espera aunque haya recibido menos que el total publicado.

Un grupo nuevo empieza en la primera posición disponible (`earliest`). Si una partición contiene 20 mensajes antiguos y después 20 nuevos, leer 20 desde el principio devuelve los antiguos. Kafka no distingue las demos.

Para aislar el ejemplo, ejecuta `make kafka-reset`: **elimina los mensajes y offsets de los tres brokers** y espera a que se reinicien. No elimina el lake ni PostgreSQL. Las semillas de los ejemplos son ilustrativas: si conservas los archivos, usa semillas nuevas para no reutilizar eventos.

Primero se inicia un consumer en cada una de tres terminales:

```bash
make consume-events-partial EVENT_COUNT=100 KAFKA_CONSUMER_GROUP=partition-demo KAFKA_CONSUMER_ID=consumer-1
make consume-events-partial EVENT_COUNT=100 KAFKA_CONSUMER_GROUP=partition-demo KAFKA_CONSUMER_ID=consumer-2
make consume-events-partial EVENT_COUNT=100 KAFKA_CONSUMER_GROUP=partition-demo KAFKA_CONSUMER_ID=consumer-3
```

Después se publican los eventos desde una cuarta terminal:

```bash
make produce-events EVENT_COUNT=100 EVENT_SEED=42
```

Kafka asigna cada partición a un solo consumer dentro del grupo. La distribución de eventos no tiene por qué ser uniforme porque se calcula a partir de `session_id`. Si se añaden más consumers que particiones, alguno quedará sin asignación.

### Demo de failover

Con los tres brokers healthy, se puede detener el primero y continuar publicando mediante los otros bootstrap servers:

```bash
make kafka-reset
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20 KAFKA_CONSUMER_GROUP=failover-demo
make kafka-stop-broker-1
make kafka-ps
make produce-events EVENT_COUNT=20 EVENT_SEED=43
make consume-events EVENT_COUNT=20 KAFKA_CONSUMER_GROUP=failover-demo
make kafka-start-broker-1
```

El primer consumo inicializa el grupo y permite que Kafka cree `__consumer_offsets` con los tres brokers disponibles. El factor de replicación 3 conserva una copia de cada partición en todos los brokers. `min.insync.replicas=2` junto con `acks="all"` permite perder un broker sin aceptar escrituras que solo existan en una única copia. Perder dos brokers deja al cluster sin suficientes réplicas sincronizadas para publicar de forma segura.

La demo de failover se valida ejecutando los clientes dentro del entorno Linux/Docker. La ejecución directa desde Windows puede presentar timeouts de bootstrap al apagar uno de los brokers.

En las pruebas locales con Windows y `kafka-python==3.0.11`, un cliente nuevo puede agotar el timeout al intentar conectar con el broker detenido antes de probar otro bootstrap server. El mismo diagnóstico en Linux sí continúa con el servidor disponible. Para evitar esa limitación en Windows, los dos comandos ejecutados con `kafka-1` detenido pueden indicar únicamente los endpoints disponibles:

```bash
make produce-events EVENT_COUNT=20 EVENT_SEED=43 KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9093,127.0.0.1:9094
make consume-events EVENT_COUNT=20 KAFKA_CONSUMER_GROUP=failover-demo KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9093,127.0.0.1:9094
```

Esta variable se aplica solo a esos comandos; no modifica `.env` ni el factor de replicación del topic. El producer y el consumer usan directamente los clientes estándar de la librería.

## ES — Qué hacer si se repite un evento

Si calidad ve dos copias del mismo `event_id` en la selección, rechaza ambas. Si se aprobaron por separado, el warehouse conserva la primera. El [análisis con Spark](spark_local.md) cuenta una sola vez los eventos idénticos y detiene la publicación si el contenido difiere. Consulta [qué repetir según la etapa](idempotency.md).

## ES — Limitaciones

- Tres brokers combinados KRaft, tres particiones y factor de replicación tres.
- El failover es una demostración local; no incluye persistencia de Kafka, seguridad de red, monitorización ni operación productiva.
- Sin Schema Registry, Avro, Kafka Connect ni procesamiento continuo.
- El consumer procesa lotes finitos para demos controladas.
- La tabla de eventos es incremental, pero los modelos dbt se reconstruyen como tablas completas.
- El histórico streaming presupone la misma generación sintética que las dimensiones batch. Regenerar clientes o productos con otra seed o volumen exige iniciar una demo limpia; conservar los eventos anteriores podría dejar IDs inexistentes o reutilizados.
- La calidad aún no contrasta `customer_id` y `product_id` contra una snapshot relacional de referencia.
- La unicidad se comprueba dentro de los ficheros y la `event_date` seleccionados, no mediante un índice global de todo el histórico.
- La CI no levanta Kafka. La prueba de integración de la DLQ se ejecuta en local con los tres brokers.

---

## EN — Following a session and resuming consumption

A customer views a book and adds it to the cart. Reconstructing the session requires keeping both actions in order, even if the process writing to the lake is offline when they are published.

The [producer](../src/streaming/produce_web_events.py) reads customer and product IDs from PostgreSQL, generates a batch of UTF-8 JSON events and publishes them to a **topic**, a channel named `retailpulse.web_events`. The [consumer](../src/streaming/consume_web_events.py) can read them later while Kafka retains them. It does not run continuously.

| Example within the topic | Partition | Offset | Key (`session_id`) |
|---|---:|---:|---|
| View the book | 0 | 17 | A |
| Another visitor's view | 1 | 17 | B |
| Add the book to the cart | 0 | 18 | A |

A **partition** is an ordered sequence of messages. An **offset** is a position within that sequence: offset 17 in partition 0 and offset 17 in partition 1 are different messages. With the same key and a stable partition count, A's events go to the same partition. There is no global order across A and B.

The group stores the next position per partition. After these three messages it should resume at 19 and 18 respectively. The offset identifies a delivery within a topic partition; `event_id` identifies the action even if published again at another position.

### Unprocessable messages and offset commits

The consumer routes messages it cannot store in raw to the dead letter queue, `retailpulse.web_events.dlq`. This includes null values, keys or values with invalid UTF-8 encoding, malformed JSON or JSON that is not an object, and events without a valid, timezone-aware `occurred_at`. That timestamp determines the UTC date partition in raw. Business rules apply later: for example, an otherwise readable event with `product_id=-5` reaches raw and moves to rejected during quality validation.

The consumer commits the next offset for each partition only after it has synced and closed the raw files and Kafka has acknowledged every DLQ message (`acks=all`). A write or publication failure leaves the batch uncommitted. On restart, messages that already reached their destination may appear again (*at-least-once*). A batch containing only unprocessable messages can complete without creating a raw file.

For example, stopping after writing offset 18 but before committing 19 can cause 18 to be written again. The `--count` limit includes both destinations: 19 valid messages and one unreadable message should yield `raw=19; dlq=1`. If the wait expires before the requested count is reached, normal mode fails before writing or committing. The group demo accepts partial batches.

The DLQ preserves the original key and value, including nulls. The `source_topic`, `source_partition` and `source_offset` headers identify the source record; `source_timestamp_ms` preserves its Kafka timestamp and `error_reason` describes why it was routed to the DLQ.

The consumer creates the DLQ on demand. The local configuration uses three partitions, a replication factor of 3 and `cleanup.policy=delete`: records are subject to retention but are not compacted by key. For a failover test, the DLQ must exist before a broker is stopped.

The integration test uses isolated topics and consumer groups. With all three brokers running and `RUN_KAFKA_INTEGRATION=1` set, the command is `python -m pytest -q tests/integration/test_kafka_dlq.py`.

## EN — Event, raw and bronze storage

Each payload contains:

- `event_id`
- `event_type`
- UTC `occurred_at`
- `session_id`
- nullable `customer_id`
- `product_id`

The generator uses a fixed UTC start time so the same `count` and `seed` reproduce timestamps as well as the other fields.

Events only reference `customer_id` and `product_id` values that exist in the PostgreSQL source. A null `customer_id` represents anonymous browsing. Every generated session appears at least once in the batch and keeps the same customer —or remains anonymous— across all its events. The `session_id` includes the simulation seed so batches generated with different seeds do not reuse the same session.

### Flow dates

The project distinguishes three different times:

- `occurred_at` represents when the event happened in simulated business time. It currently starts on `2026-01-01`, the same reference date used by the relational generator, so customers and products already exist when referenced.
- The Kafka `timestamp` uses the default `CreateTime` mode: it represents the record timestamp assigned by the producer when publishing. It is not the broker append time; that would require Kafka to use `LogAppendTime`.
- `load_date` belongs to the batch pipeline and identifies the selected PostgreSQL load; it is not the creation date of its records and does not have to match `event_date`.

The raw `event_date=YYYY-MM-DD` partition is derived from `occurred_at`. Therefore, publishing events today with `occurred_at=2026-01-01` represents a reproducible historical replay rather than a strict real-time simulation.

Messages are written to:

```text
data/raw/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.jsonl
```

Each line uses an envelope with separate `kafka` and `payload` objects, as shown in the Spanish example above. This keeps business data separate from transport metadata. The filename contains a unique `run_id`, and exclusive file creation prevents a previous run from being overwritten silently.

Bronze conversion reads those envelopes, flattens the payload and Kafka metadata into columns, and writes Parquet:

```text
data/bronze/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.parquet
```

Each raw file maps to one bronze file with the same `run_id`. In addition to event columns, bronze keeps `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp` and `kafka_key`, and adds `ingestion_id`, `ingested_at`, `source_system`, `source_table` and `source_file`. The four integer fields also keep a `*_raw_value` containing their original JSON scalar. This lets `true`, `1.0`, `"01"` or `"bad-id"` reach quality without silent coercion or a Parquet failure. This is a structural transformation: it does not yet approve or reject events through business rules.

## EN — Event quality and publication

Validation processes the selected bronze files together so duplicates can be detected even across different `run_id` values. It checks:

- required, UUID and unique `event_id` values;
- the accepted `event_type` domain;
- UTC `occurred_at` values matching the `event_date` partition;
- positive integer IDs, while allowing a null `customer_id`;
- `kafka_key` matching `session_id`;
- expected topic and non-negative partition and offset;
- uniqueness of `(kafka_topic, kafka_partition, kafka_offset)` within each `run_id`;
- technical provenance for every bronze file.

Valid and invalid rows are written separately while preserving the same `run_id`:

```text
data/silver/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>.parquet
data/rejected/kafka/web_events/event_date=YYYY-MM-DD/web_events_<run_id>_rejected.parquet
data/audit/streaming_quality_runs.parquet
```

Silver adds `quality_run_id` and `quality_checked_at` and publishes normalized integers. Quality validates each `*_raw_value` type and range once and rebuilds the integer columns from those values. The `*_raw_value` columns remain only in bronze and rejected for diagnosis. Rejected also adds `rejection_reason`. Audit records counts and status per file; an invalid bronze technical contract blocks publication for that file and is recorded as `failed`.

## EN — Warehouse and dbt

`load_streaming_silver_to_warehouse` requires the latest approved audit record, checks `quality_run_id`, counts and `ingestion_id`, and appends only silver to `warehouse_source.web_events`. The table preserves earlier runs; `event_id` is its primary key and `ON CONFLICT DO NOTHING` makes reloading an event idempotent.

dbt exposes `stg_web_events` and builds:

- `fact_web_events`: one row per `event_id`;
- `fact_web_sessions`: one row per `session_id`, with view, cart and distinct-product counts.

Tests cover keys, domains, customer/product relationships, staging-to-fact reconciliation and one identified customer per session.

### Controlled rejected-record demo

A normal execution may produce zero rejected rows. To demonstrate the quality path without contaminating the normal run, the demo copies an existing bronze file into the isolated `data/demo` lake, creates its matching raw file there and introduces four anomalies affecting five rows: an invalid `event_type`, a negative `product_id`, a date outside the partition and one duplicated Kafka position affecting two rows.

```bash
make quality-events-demo EVENT_DATE=2026-01-01 EVENT_RUN_ID=<source_run_id>
```

When the normal partition contains only one bronze file, `EVENT_RUN_ID` can be omitted. The demo uses `quality-demo` as its `run_id`, requires at least five rows and replaces only its own files when rerun. Its raw, bronze, silver, rejected and audit outputs remain under `data/demo`, so an unscoped normal validation cannot discover them. It is demonstration material and must not be used as a normal source.

## EN — Local execution

Host-side configuration lives in `.env`:

```dotenv
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094
KAFKA_TOPIC_WEB_EVENTS=retailpulse.web_events
KAFKA_TOPIC_PARTITIONS=3
KAFKA_TOPIC_REPLICATION_FACTOR=3
```

Inside the Docker network, the brokers advertise `kafka-1:19092`, `kafka-2:19092` and `kafka-3:19092`. The topic replicates each partition across all three brokers and requires at least two in-sync replicas for writes using `acks="all"`.

### First batch: 20 events

Follow the [batch runbook](runbook.md) through `make load-warehouse`. The producer needs a populated store and dbt needs all six batch tables. If already prepared, do not regenerate the store.

Each container acts as both broker (storing messages) and KRaft controller (managing the cluster). The producer creates the topic or increases its partition count. It cannot decrease the count or change the replication factor of an existing topic.

```bash
make kafka-up
make kafka-ps
```

Wait until all three brokers are `healthy`. Start the first example with an empty topic:

```bash
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20
```

Expected result: `raw=20; dlq=0`. Replace `<run_id>` with the identifier printed in `web_events_<run_id>.jsonl`.

```bash
make bronze-events EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make quality-events EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make load-events-warehouse EVENT_DATE=2026-01-01 EVENT_RUN_ID=<run_id>
make dbt-run
make dbt-test
make kafka-down
```

Use Python **instead of** Make if preferred. Without `--run-id`, conversion and validation process the whole date. The warehouse loader needs one explicit run if several exist:

```bash
python -m src.streaming.produce_web_events --count 20 --seed 42
python -m src.streaming.consume_web_events --count 20
python -m src.streaming.raw_to_bronze --event-date 2026-01-01
python -m src.streaming.validate_web_events --event-date 2026-01-01
python -m src.warehouse.load_streaming_silver_to_warehouse --event-date 2026-01-01 --run-id <run_id>
```

`--run-id` converts a single raw file. When omitted, every file in the partition is processed. The consumer exposes this identifier in the `web_events_<run_id>.jsonl` filename. Reprocessing means reusing that `run_id` through raw, bronze, quality and warehouse without producing or consuming the batch again.

A new batch is produced and consumed again with an `EVENT_SEED` that has not been used before. Do not reuse a seed with another `EVENT_COUNT`: the count changes the generation sequence and could associate an earlier `event_id` with different content. Repeating conversion for an existing `run_id` keeps its same bronze path.

### Consumer-group demo

Three consumers sharing the same `group-id` divide the three partitions among themselves. Every instance uses a different `consumer-id` so it can be identified. `--allow-partial` lets each consumer finish on idle timeout even when it received fewer messages than the total published count.

A new group starts at the earliest available position (`earliest`). If one partition holds 20 old messages followed by 20 new ones, reading 20 from the beginning returns the old ones. Kafka does not distinguish demos.

Run `make kafka-reset` to isolate the example. It **removes messages and offsets on all three brokers** and waits for them to restart. It leaves the lake and PostgreSQL untouched. The example seeds are illustrative: use fresh seeds if you keep the files to avoid reusing events.

Start one consumer in each of three terminals first:

```bash
make consume-events-partial EVENT_COUNT=100 KAFKA_CONSUMER_GROUP=partition-demo KAFKA_CONSUMER_ID=consumer-1
make consume-events-partial EVENT_COUNT=100 KAFKA_CONSUMER_GROUP=partition-demo KAFKA_CONSUMER_ID=consumer-2
make consume-events-partial EVENT_COUNT=100 KAFKA_CONSUMER_GROUP=partition-demo KAFKA_CONSUMER_ID=consumer-3
```

Then publish the events from a fourth terminal:

```bash
make produce-events EVENT_COUNT=100 EVENT_SEED=42
```

Kafka assigns each partition to only one consumer within the group. Event distribution need not be even because it is derived from `session_id`. If there are more consumers than partitions, one of them receives no assignment.

### Failover demo

With all three brokers healthy, the first one can be stopped while publishing continues through the remaining bootstrap servers:

```bash
make kafka-reset
make produce-events EVENT_COUNT=20 EVENT_SEED=42
make consume-events EVENT_COUNT=20 KAFKA_CONSUMER_GROUP=failover-demo
make kafka-stop-broker-1
make kafka-ps
make produce-events EVENT_COUNT=20 EVENT_SEED=43
make consume-events EVENT_COUNT=20 KAFKA_CONSUMER_GROUP=failover-demo
make kafka-start-broker-1
```

The initial consumption initializes the group and lets Kafka create `__consumer_offsets` while all three brokers are available. Replication factor 3 keeps one copy of every partition on each broker. `min.insync.replicas=2` together with `acks="all"` allows one broker to fail without accepting writes stored on only one copy. Losing two brokers leaves the cluster without enough in-sync replicas for safe publishing.

The failover demo is validated with the clients running inside the Linux/Docker environment. Running them directly from Windows may produce bootstrap timeouts after one broker is stopped.

In local tests on Windows with `kafka-python==3.0.11`, a new client may exhaust its timeout connecting to the stopped broker before trying another bootstrap server. The same diagnostic on Linux does continue to the available server. To avoid this limitation on Windows, the two commands run while `kafka-1` is stopped can specify only the available endpoints:

```bash
make produce-events EVENT_COUNT=20 EVENT_SEED=43 KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9093,127.0.0.1:9094
make consume-events EVENT_COUNT=20 KAFKA_CONSUMER_GROUP=failover-demo KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9093,127.0.0.1:9094
```

This variable applies only to those commands; it changes neither `.env` nor the topic replication factor. The producer and consumer use the library's standard clients directly.

## EN — What happens on replay

Quality rejects both copies of a duplicate `event_id` in the same selection. If approved separately, the warehouse keeps the first. [Spark](spark_local.md) counts identical events once and stops publication on conflicting payloads. See [reruns by stage](idempotency.md).

## EN — Limitations

- Three combined KRaft brokers, three partitions and replication factor three.
- Failover is a local demonstration; it does not include Kafka persistence, network security, monitoring or production operations.
- No Schema Registry, Avro, Kafka Connect or continuous processing.
- The consumer processes finite batches for controlled demos.
- The event table is incremental, but dbt models are rebuilt as full tables.
- Streaming history assumes the same synthetic dataset generation as the batch dimensions. Regenerating customers or products with a different seed or volume requires a clean demo; keeping earlier events could leave missing or reused IDs.
- Quality does not yet compare `customer_id` and `product_id` against a relational reference snapshot.
- Uniqueness is checked within the selected files and `event_date`, not through a global index over the full history.
- CI does not start Kafka. The DLQ integration test runs locally against all three brokers.
