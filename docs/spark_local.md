# PySpark local: ¿el cliente ya había comprado ese producto?

## ES — Para qué usamos Spark

**Cuando un cliente consulta un producto o lo añade al carrito, ¿ya lo había comprado?** Los eventos web de Kafka registran la acción y su hora. Los pedidos y pagos de PostgreSQL permiten reconstruir el historial de compra. Para responder a la pregunta hay que relacionar ambas fuentes por cliente y producto y comparar las fechas.

Spark lee los archivos Parquet validados de silver y calcula un resumen. PySpark es la interfaz de Python que permite definir esas operaciones. El análisis no consume mensajes en directo ni modifica el warehouse. Una visita posterior a una compra indica interés en el producto, pero no demuestra una segunda venta.

En v2.1, `local[2]` permite ejecutar hasta dos tareas de Spark a la vez en un solo equipo. No se necesita un clúster. Para lotes pequeños, el coste de coordinar las tareas puede hacer que pandas termine antes.

### Un ejemplo de principio a fin

En los pedidos completados, el cliente **7** pagó el libro **42** el 20 y el 27 de diciembre. El cliente **8** pagó ese mismo libro por primera vez el 30 de diciembre a las 12:00 UTC. El 30 de diciembre de 2026 se registran estos cinco eventos sobre el libro:

| Evento | Cliente | Hora UTC | Acción | ¿Ya lo había comprado? |
|---|---|---|---|---|
| E1 | 7 | 09:00 | Ver producto | Sí: su primer pago fue el día 20. |
| E2 | 7 | 10:00 | Ver producto | Sí: es otra visita del mismo cliente. |
| E3 | 8 | 11:00 | Ver producto | No: aún no había pagado. |
| E4 | Sin identificar | 11:30 | Ver producto | No lo sabemos: es anónimo. |
| E5 | 8 | 12:00 | Añadir al carrito | No hay un pago **anterior**: coincide la hora exacta. |

### Resultado esperado

Los cinco eventos forman cuatro grupos. Las dos visitas del cliente 7 se agrupan porque coinciden en fecha, categoría, tipo de evento e historial de compra. Sus dos compras anteriores no multiplican las visitas.

| `event_date` | `category` | `event_type` | `purchase_history` | `event_count` |
|---|---|---|---|---:|
| 2026-12-30 | Books | product_view | prior_purchase | 2 |
| 2026-12-30 | Books | product_view | no_prior_purchase | 1 |
| 2026-12-30 | Books | product_view | anonymous | 1 |
| 2026-12-30 | Books | add_to_cart | no_prior_purchase | 1 |

La suma de `event_count` es 5. El último grupo incluye la acción de las 12:00: un pago simultáneo no cumple la condición de compra anterior.

### Cómo se traduce al código

En [`summarize()`](../src/spark/purchase_activity.py) puedes seguir el ejemplo en tres pasos:

1. **Encontrar la primera compra.** Se unen pedidos, pagos y líneas de pedido por `order_id`: el pedido aporta el cliente, el pago aporta la fecha y la línea aporta el producto. Solo cuentan pedidos `completed` con pago `paid`. Para cada pareja cliente–producto se conserva la fecha de pago más antigua.
2. **Clasificar cada evento.** Se busca esa pareja por `customer_id` y `product_id`. Si el primer pago es estrictamente anterior al evento (`payment_date < occurred_at`), la etiqueta es `prior_purchase`. Si hay cliente pero no consta ese pago anterior en los datos elegidos, es `no_prior_purchase`. Si falta el cliente, es `anonymous`.
3. **Contar.** Se agrupa por día UTC del evento, categoría del producto, tipo de evento y etiqueta. Cada fila de salida es un grupo observado; `event_count` dice cuántos eventos contiene.

### Qué entradas elegir y dónde queda el resultado

- **Compras:** `--load-date` elige una sola copia de las tablas batch. Las seis deben tener aprobación de calidad en la misma ejecución. El cálculo usa cinco: clientes, productos, pedidos, líneas y pagos; no necesita inventario.
- **Eventos:** `--event-run FECHA:RUN_ID` elige un lote concreto. La fecha es el día del evento y el ID se toma del nombre `web_events_RUN_ID.parquet`, no de la ejecución de calidad. Usa lotes de la misma simulación que las compras: dos simulaciones distintas pueden reutilizar el mismo ID para clientes distintos.
- **Controles:** se comprueban la última auditoría (`passed` o `warning`), los recuentos y que silver corresponda a la ingesta bronze actual. Si un evento se entregó dos veces con idéntico contenido de negocio, cuenta una vez. Si el mismo `event_id` trae datos distintos, o una referencia a cliente o producto no existe, el análisis se detiene sin publicar.
- **Salida:** el resumen se guarda en `data/analytics/purchase_activity/load_date=FECHA/<selección>.parquet`. En sus metadatos, `retailpulse.inputs` identifica los archivos y ejecuciones usados. Repetir la misma selección reemplaza el resultado solo al terminar correctamente. No reescribas las entradas mientras corre el análisis: la comprobación final no bloquea el lake.

## EN — What does Spark do here?

A web event tells us that someone viewed a product or added it to their cart. A paid order tells us who bought it and when. **Spark combines those two facts to answer a different question: had this customer already bought this product when the event happened?** It reads approved silver Parquet and computes a summary. It does not consume live Kafka messages, update the warehouse or treat a cart addition as a sale. Spark can divide work into tasks; `local[2]` runs up to two at a time on one machine, without Docker.

### Worked example

Customer 7 paid for book 42 on December 20 and again on December 27. Customer 8 first paid for the book at noon on December 30. The following five events occurred on December 30, 2026:

| Event | Customer | UTC time | Action | Previous purchase? |
|---|---|---|---|---|
| E1 | 7 | 09:00 | Product view | Yes, the first payment was on December 20. |
| E2 | 7 | 10:00 | Product view | Yes, this is a second view. |
| E3 | 8 | 11:00 | Product view | No earlier payment. |
| E4 | Unidentified | 11:30 | Product view | Unknown, the visitor is anonymous. |
| E5 | 8 | 12:00 | Add to cart | No earlier payment: the timestamps match exactly. |

### Expected result

The five events form four groups. Customer 7's two views share the same date, category, event type and purchase history. The two previous purchases do not multiply those views.

| `event_date` | `category` | `event_type` | `purchase_history` | `event_count` |
|---|---|---|---|---:|
| 2026-12-30 | Books | product_view | prior_purchase | 2 |
| 2026-12-30 | Books | product_view | no_prior_purchase | 1 |
| 2026-12-30 | Books | product_view | anonymous | 1 |
| 2026-12-30 | Books | add_to_cart | no_prior_purchase | 1 |

The sum of `event_count` is 5. The cart action at noon has no earlier payment because the comparison is strict.

### How the calculation works

In [`summarize()`](../src/spark/purchase_activity.py) the calculation has three steps:

1. **Find the first purchase.** Join orders with status `completed`, payments with status `paid` and order lines on `order_id`. Keep the earliest payment date for each customer–product pair.
2. **Classify events.** A payment with `payment_date < occurred_at` gives `prior_purchase`. Identified customers without a recorded earlier payment get `no_prior_purchase`. Unidentified visitors get `anonymous`.
3. **Count events.** Group by UTC event date, product category, event type and purchase history. Each output row represents one observed group.

### Choosing inputs and locating the output

Select one batch load date and explicit Kafka event runs from the same simulation. Quality must approve all six batch tables and each selected event run; inventory is not used in the calculation. Counts and ingestion IDs are checked against audit and bronze. Identical event replays count once; conflicting payloads or unknown references stop publication. The output under `data/analytics/purchase_activity` records its input manifest in `retailpulse.inputs`. Rerunning the same selection replaces the file only on success. Do not rewrite inputs concurrently: the final check does not lock the lake.

## Ejecutar / Run (PowerShell)

Java 17 y un entorno Python separado / Java 17 and a separate Python environment:

```powershell
# Solo al crear el entorno / Only when creating the environment
py -3.11 -m venv .venv-spark
.\.venv-spark\Scripts\python.exe -m pip install -r requirements-spark.txt

# Localizar lotes disponibles / Find candidate runs (approval is checked by the CLI)
Get-ChildItem data/silver/kafka/web_events -Recurse -Filter *.parquet | Select-Object -ExpandProperty FullName
# Ejemplo: sustituir la fecha batch y el lote / Example: substitute your batch date and event run
.\.venv-spark\Scripts\python.exe -m src.spark.run --load-date 2026-12-09 --event-run 2026-01-01:demo --compare-pandas

# Tests independientes, con Parquet temporal / Standalone tests, with temporary Parquet
.\.venv-spark\Scripts\python.exe -m pip install pytest==9.1.1
.\.venv-spark\Scripts\python.exe -m pytest -q tests/test_spark_purchase_activity.py
```

Repite `--event-run` para añadir lotes. `--data-root` permite usar otro lake con la misma estructura. Para inspeccionar el resultado, sustituye la ruta por la que imprime el comando / Repeat `--event-run` to include additional runs; `--data-root` selects another lake with the same layout. To inspect the output, use the path printed by the command:

```powershell
.\.venv-spark\Scripts\python.exe -c "import sys, pyarrow.parquet as pq; f=pq.ParquetFile(sys.argv[1]); print(f.read().to_pylist()); print(f.schema_arrow.metadata[b'retailpulse.inputs'].decode())" "RUTA_AL_RESULTADO.parquet"
```

**Comparación con pandas / Comparing with pandas.** `--compare-pandas` verifica que ambos motores obtengan el mismo recuento en cada grupo. Los tiempos incluyen lectura y cálculo, no el arranque de la JVM, la auditoría ni la publicación. Spark se ejecuta primero; las cachés pueden influir. Úsalo con muestras pequeñas: pandas carga las entradas en memoria, mientras que Spark recoge solo el resumen final para publicarlo.

The comparison checks every group on the same inputs. Timings cover reading and calculation, not JVM startup, audit or publication. Spark runs first, so caching can affect the measurements. Use small samples for pandas; this is a correctness check, not a scalability benchmark.
