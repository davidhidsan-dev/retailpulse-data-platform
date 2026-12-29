# Delta Lake · Gold

## ES — ¿Qué cambió en el informe?

El cliente 7 vuelve a ver un libro que ya había comprado. Un primer lote registra una visita. En el siguiente aparece la misma visita y otra nueva. El informe debe pasar de **1 a 2**, no a 3. Y si volvemos a procesar ambos lotes, debe seguir mostrando 2.

[Spark](spark_local.md) ya resuelve la parte de negocio: cuenta una sola vez cada evento y comprueba si el pago fue anterior a la visita. [Delta](../src/spark/delta_gold.py) resuelve la publicación. A los archivos Parquet les añade un registro de transacciones (`_delta_log`) que indica qué archivos forman cada versión de la tabla. Podemos consultar tanto el informe actual como el anterior.

### Qué guardamos y por qué

- **Bronze y Silver** siguen en Parquet. Conservamos las entradas, los controles de calidad y los lectores actuales. No hace falta convertir las seis tablas de PostgreSQL.
- **Gold** es el resumen de actividad. Hay una tabla Delta independiente por fecha batch en `data/gold/purchase_activity/load_date=FECHA/`. No se lee como una carpeta de Parquet: incluiría archivos de versiones antiguas.

Cada publicación describe **el informe completo para esa fecha batch**. Si quieres incluir A y B, indica los dos lotes. Si publicas solo B, los grupos exclusivos de A salen del informe actual. Para comparar selecciones sin cambiar Gold, sigue disponible la [salida Parquet por selección](../src/spark/run.py).

### De Silver a una versión de Gold

1. [Seleccionar entradas](../src/spark/inputs.py). Se comprueban la última auditoría, los recuentos y la procedencia de Silver frente a Bronze. Usa lotes de la misma tienda. Una selección sin eventos válidos no puede vaciar Gold.
2. [Calcular](../src/spark/purchase_activity.py). Un mismo `event_id` con dos contenidos diferentes detiene la carga. Solo el resumen pequeño pasa por el driver. Antes de escribir se vuelven a verificar las entradas.
3. **Publicar**. La primera escritura crea la versión 0. Después, `MERGE` identifica cada grupo por día UTC del evento, categoría, acción e historial de compra. Actualiza el recuento en vez de sumarlo, inserta grupos nuevos y retira los que ya no aparecen. El historial guarda las rutas, los recuentos y los IDs de ingesta y calidad en `userMetadata`.

La transacción ACID abarca una tabla: el lector ve la versión anterior o la nueva completa. No bloquea los Parquet de entrada ni incluye PostgreSQL. En este entorno de archivos locales usa un solo escritor y no regeneres Silver durante el cálculo. Repetir una carga puede crear una versión y reescribir archivos sin cambiar las cifras.

### Qué hemos comprobado

Con 20 eventos, Standalone publicó 11 grupos. Al repetir la carga en `local[2]` no se insertó, actualizó ni eliminó ningún grupo. Ambas versiones coincidieron fila por fila con el resultado de pandas. En las [pruebas con datos temporales](../tests/test_delta_gold.py), el primer lote contenía una visita y la selección ampliada sumó seis eventos únicos: se actualizó un grupo y se insertaron cuatro.

- **Time Travel**: `history` resume las últimas 20 versiones y `history --details` muestra sus métricas y entradas. `show --version 0` lee la primera versión sin restaurarla.
- **Esquema**: Delta rechaza una columna inesperada, `load_date`, sin publicar una versión (*schema enforcement*). Para incorporarla a la tabla de prueba autorizamos el cambio solo en esa escritura con `mergeSchema=true` (*schema evolution*). La nueva fila tiene fecha y las cuatro anteriores muestran `null`.
- **Mantenimiento**: `OPTIMIZE` compactó dos archivos en uno sin cambiar las filas. `maintain` ejecuta la compactación y luego `VACUUM DRY RUN`: muestra candidatos, no los borra. El borrado real se prueba únicamente en una tabla temporal, con la retención predeterminada de siete días. Si se eliminan archivos necesarios para una versión, ya no se podrá leer.

## EN — What changed in the report?

Customer 7 views a book they already bought. The first run records one visit. A second run contains the same visit and one new visit. The report should go from **1 to 2**, not 3. Processing both runs again should still give 2.

[Spark](spark_local.md) already handles the business logic: it counts each event once and checks whether payment came before the visit. [Delta](../src/spark/delta_gold.py) handles publication. Alongside the Parquet files it keeps a transaction log (`_delta_log`) describing which files belong to each table version. We can read both the current report and the previous one.

### What we store and why

- **Bronze and Silver** stay in Parquet. Existing inputs, quality checks and readers keep working. None of the six PostgreSQL tables needs converting.
- **Gold** holds the activity summary. Each batch date has its own Delta table at `data/gold/purchase_activity/load_date=DATE/`. Reading it as a folder of Parquet files could include obsolete versions.

Each publication defines **the full report for that batch date**. To include A and B, pass both runs. Publishing B alone removes groups unique to A from the current report. To compare selections without changing Gold, use the existing [per-selection Parquet output](../src/spark/run.py).

### From Silver to a Gold version

1. [Select inputs](../src/spark/inputs.py). Check the latest audit, row counts and Silver provenance against Bronze. Use runs from the same store. A selection with no valid events cannot clear Gold.
2. [Compute](../src/spark/purchase_activity.py). Conflicting payloads under one `event_id` stop the load. Only the small summary goes through the driver. Inputs are checked again before writing.
3. **Publish**. The first write creates version 0. Then `MERGE` matches groups by UTC event date, category, action and purchase history. It replaces counts instead of adding to them, inserts new groups and removes missing ones. The history records paths, row counts, ingestion IDs and quality IDs in `userMetadata`.

The ACID transaction covers one table: readers see either the previous version or the complete new one. It does not lock the input files or include PostgreSQL. Use one writer on this local filesystem and do not regenerate Silver during computation. A replay can create a version and rewrite files without changing the figures.

### What we checked

Standalone published 11 groups from 20 events. Replaying in `local[2]` inserted, updated and deleted zero groups. Both versions matched the pandas result row for row. In the [temporary tests](../tests/test_delta_gold.py), the first run held one visit. Expanding the selection to six unique events updated one group and inserted four.

- **Time Travel**: `history` summarizes the latest 20 versions and `history --details` shows their metrics and inputs. `show --version 0` reads the first version without restoring it.
- **Schema**: Delta rejects an unexpected column, `load_date`, without publishing a version (*schema enforcement*). We allow the change on the test table for that write only with `mergeSchema=true` (*schema evolution*). The new row has a date and the four earlier rows have `null`.
- **Maintenance**: `OPTIMIZE` compacted two files into one without changing the rows. `maintain` runs compaction and then `VACUUM DRY RUN`, which lists candidates without deleting them. Actual vacuum runs only on a temporary test table with the default seven-day retention. Versions that need removed files can no longer be read.

## ES / EN — Ejecución / Running the report

Parte del [batch y los eventos validados](runbook.md). Sustituye la fecha batch y el identificador de ejemplo por los tuyos. La fecha del evento puede ser distinta. Añade otro `--event-run FECHA:ID` por cada lote adicional. La primera sesión descarga los JAR de Maven Central.

Start with [approved batch and event data](runbook.md). Substitute your batch date and run ID. The event date can differ. Repeat `--event-run DATE:ID` for each additional run. The first session downloads the JARs from Maven Central.

### Docker · Spark Standalone

El driver y los workers comparten `data/gold` con escritura. En Linux, crea la carpeta con permisos para el usuario del contenedor antes de arrancar. Las entradas siguen en solo lectura.

The driver and workers share write access to `data/gold`. On Linux, create this directory with write access for the container user before startup. Inputs remain read-only.

```bash
make spark-up
make delta-cluster ARGS="--load-date 2026-12-14 publish --event-run 2026-01-01:0c6deb85-a7ab-45f9-bc4a-4f8cbbecb4c2"
make delta-cluster ARGS="--load-date 2026-12-14 show"
make delta-cluster ARGS="--load-date 2026-12-14 history"
make delta-cluster ARGS="--load-date 2026-12-14 history --details"
make delta-cluster ARGS="--load-date 2026-12-14 show --version 0"
make delta-cluster ARGS="--load-date 2026-12-14 maintain"
make delta-test-cluster
```

En Windows sin Hadoop nativo, usa el mismo contenedor con `--master local[2]` para ejecutar la consulta en dos hilos sin usar los workers. Las pruebas generan sus propias entradas; no necesitan la tienda.

On Windows without native Hadoop, use the same container with `--master local[2]` to run on two threads without using the workers. Tests generate their own inputs and do not require the store.

```bash
make delta-cluster ARGS="--master local[2] --load-date 2026-12-14 show"
make spark-down
```

### Local · Linux

Con el [entorno de Spark](spark_local.md) activo (Python 3.11 y Java 17), sustituye `delta-cluster` por `delta-local` en los comandos de consulta o publicación. Usa un proceso distinto para las pruebas Delta: los JAR se cargan al iniciar la JVM.

With the [Spark environment](spark_local.md) active (Python 3.11 and Java 17), replace `delta-cluster` with `delta-local` to query or publish. Run Delta tests in a separate process: the JVM loads the JARs at startup.

```bash
python -m pip install -r requirements-spark.txt pytest==9.1.1
make delta-test
make delta-local ARGS="--load-date 2026-12-14 history"
```

`make reset-demo` no elimina Gold. Al cambiar de simulación, usa otra fecha batch o un `--data-root` independiente. / `make reset-demo` leaves Gold intact. Use another batch date or an independent `--data-root` when switching simulations.

[Compatibilidad de Delta 4.5.0 con Spark 4.3.0 / Version compatibility](https://github.com/delta-io/delta/releases/tag/v4.5.0) · [Historial y retención / History and retention](https://docs.delta.io/delta-utility/)
