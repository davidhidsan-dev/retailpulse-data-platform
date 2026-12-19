# Spark Standalone

## ES — Qué cambia al distribuir la consulta

RetailPulse cruza las visitas a un producto con los pagos anteriores del mismo cliente. Al repartir la [consulta de compras previas](spark_local.md) entre dos workers, queríamos comprobar dos cosas: **si terminaba antes y si podía terminar al perder un worker**.

Hasta diez millones de eventos, pandas fue más rápido. Con cien millones, **ambos modos de Spark terminaron en unos seis minutos y medio**, mientras que la referencia pandas superó la memoria asignada. En otra prueba, Spark pudo terminar incluso después de perder un worker.

## ES — Una consulta, dos formas de ejecutarla

En `local[2]`, Spark utiliza dos hilos en el mismo proceso. En [Standalone en modo cliente](https://spark.apache.org/docs/4.3.0/spark-standalone.html), el master asigna recursos y el driver, en su propio contenedor, reparte las tareas entre los executors de los dos workers. Ambos modos ejecutan la [misma transformación](../src/spark/purchase_activity.py).

Hay dos puntos de entrada, según lo que se quiera comprobar:

| Entrada | Datos | Resultado |
|---|---|---|
| [Análisis de RetailPulse](../src/spark/run.py) | Una carga batch y lotes de eventos aprobados en silver. | Un resumen con su manifiesto en `data/analytics/purchase_activity/`. |
| [Experimentos](../src/spark/benchmark.py) | Parquet generados directamente en el volumen `/experiments`, sin pasar por PostgreSQL ni Kafka. | Un Parquet por ejecución, tiempos y comparación opcional con pandas. No se publica en el lake. |

Primero verificamos el cálculo con silver: 10.000 pedidos, 18.823 líneas y 20 eventos. pandas y ambos modos de Spark coincidieron en los 11 grupos. Después aumentamos el volumen con los datos experimentales.

## ES — Comparación de rendimiento

Hasta 10 millones de eventos, ambos modos de Spark coincidieron con pandas en cada grupo. Con **100 millones**, ordenamos y comparamos directamente los dos Parquet de Spark: coincidieron los 1.810 grupos y la suma de `event_count` fue 100.000.000. La diferencia de seis segundos entre modos es pequeña para una única ejecución de cada uno.

| Eventos | Modo Spark | Grupos | pandas (s) | Arranque Spark (s) | Spark (s) | Escritura (s) |
|---:|---|---:|---:|---:|---:|---:|
| 100.000 | `local[2]` | 1.796 | 0,154 | 3,875 | 5,228 | 0,003 |
| 100.000 | Standalone | 1.796 | 0,155 | 4,266 | 11,853 | 0,003 |
| 1.000.000 | `local[2]` | 1.800 | 1,093 | 3,715 | 8,417 | 0,008 |
| 1.000.000 | Standalone | 1.800 | 1,018 | 4,242 | 17,912 | 0,007 |
| 10.000.000 | `local[2]` | 1.803 | 17,865 | 4,000 | 39,618 | 0,009 |
| 10.000.000 | Standalone | 1.803 | 17,788 | 4,035 | 55,835 | 0,010 |
| 100.000.000 | Standalone | 1.810 | — | 4,332 | 394,613 | 0,010 |
| 100.000.000 | `local[2]` | 1.810 | — | 3,911 | 388,650 | 0,012 |

<details>
<summary>Cómo interpretar esta tabla</summary>

- **Eventos** son las filas de entrada. **Grupos** son las filas del resumen: una por cada combinación de fecha UTC, categoría, tipo de evento e historial de compra. Por ejemplo, tres visitas anónimas a productos de la misma categoría en un mismo día forman un grupo con `event_count = 3`.
- **Modo Spark** indica si la consulta se ejecutó en `local[2]` o en el clúster Standalone.
- **pandas (s)** y **Spark (s)** miden la lectura de Parquet, las comprobaciones y el cálculo en segundos. Son los tiempos que se comparan entre motores.
- **Arranque Spark (s)** mide la creación de la sesión. **Escritura (s)** mide la conversión del resumen a una tabla de PyArrow y su escritura en Parquet. Ambos tiempos se miden por separado.

</details>

**Por qué aparece «—» en pandas.** La [referencia](../src/spark/pandas_reference.py) carga todos los eventos en memoria. Al probarla por separado con 100 millones, Docker detuvo el contenedor al alcanzar su límite de 8 GiB sin swap. No hay un tiempo comparable ni se probó una implementación de pandas por bloques.

Con **100 millones de eventos y 10 millones de pedidos**, los seis Parquet ocupaban 2,22 GB. Al comprobar los IDs de evento, Spark escribió datos intermedios en disco para liberar memoria (*Disk Spill* en la Spark UI): 4,73 GB en local y 1,30 GB en Standalone. Los dos hilos locales compartían 1 GiB de heap; en el clúster cada executor disponía de 1 GiB.

<details>
<summary>Condiciones de la prueba y verificación de resultados</summary>

- **Equipo:** Intel i7-12700KF, Docker Desktop con Linux y 15,5 GiB disponibles. Misma imagen para ambos modos. En esta tabla, Standalone usa dos workers con un núcleo y 1 GiB por executor. Ni pandas ni el driver local tenían ese límite de CPU.
- **Configuración:** 8 particiones iniciales de *shuffle* hasta 10 millones de eventos y 128 para 100 millones. Así, cuando Spark redistribuye los datos, cada tarea recibe una porción más pequeña. La ejecución adaptativa (AQE) sigue activa y `spark.sql.files.maxPartitionBytes=1m`.
- **Orden:** cada fila corresponde a una sesión nueva de Spark. Hasta 10 millones se ejecuta primero pandas. Las cachés y el orden pueden influir. El arranque no incluye construir la imagen.
- **Ejecución:** Spark evalúa de forma diferida. Las acciones `take(1)` y `collect()` activan el trabajo. Forzar otra acción para aislar la lectura cambiaría la prueba.
- **Verificación:** antes de escribir `result-*.parquet`, se comprueba que la suma de `event_count` coincida con el volumen generado. Por defecto, también se compara cada grupo con pandas. Con `--spark-only` se omite esa comparación y se imprime la huella SHA-256 de los grupos ordenados para contrastar ejecuciones.

</details>

### Cómo cambia el tiempo al repartir los recursos

Procesamos los mismos 100 millones de eventos con seis configuraciones. Las etiquetas indican **workers × núcleos por worker** y *heap* por executor. Así, **E · 2×4 · 2 GiB** significa dos workers de cuatro núcleos, cada uno con un executor de 2 GiB.

```mermaid
---
config:
  xyChart:
    height: 280
  themeVariables:
    xyChart:
      backgroundColor: transparent
---
xychart-beta horizontal
    x-axis ["A · 2×1 · 1 GiB", "B · 2×2 · 1 GiB", "C · 2×2 · 2 GiB", "D · 4×1 · 1 GiB", "E · 2×4 · 2 GiB", "F · 4×2 · 1 GiB"]
    y-axis "Tiempo de consulta (s)" 0 --> 400
    bar [394.613, 259.610, 229.445, 233.246, 159.186, 169.446]
```

<details>
<summary>Ver tiempos, aceleración y memoria</summary>

| Prueba | Workers × núcleos | Heap / executor | Límite / worker | Spill de IDs | Tiempo | Aceleración |
|---|---:|---:|---:|---:|---:|---:|
| A | 2 × 1 | 1 GiB | 2 GiB | 1,30 GB | 394,613 s | 1,00× |
| B | 2 × 2 | 1 GiB | 2 GiB | 4,73 GB | 259,610 s | 1,52× |
| C | 2 × 2 | 2 GiB | 3 GiB | 1,11 GB | 229,445 s | 1,72× |
| D | 4 × 1 | 1 GiB | 2 GiB | 1,30 GB | 233,246 s | 1,69× |
| E | 2 × 4 | 2 GiB | 3 GiB | 1,13 GB | 159,186 s | 2,48× |
| F | 4 × 2 | 1 GiB | 2 GiB | 4,74 GB | 169,446 s | 2,33× |

- **Heap / executor** es la memoria que la JVM de cada executor reserva para objetos y datos. **Límite / worker** es el máximo de memoria del contenedor completo, que también aloja el proceso worker.
- **Spill de IDs** mide los datos temporales que Spark escribió en disco al comprobar los IDs de evento, no el tamaño del resultado.
- **Tiempo** incluye lectura y cálculo. La **aceleración** se obtiene dividiendo el tiempo de A entre el de cada prueba. Para E: 394,613 / 159,186 ≈ 2,48×.

</details>

**E fue la configuración más rápida: 159,2 s frente a los 394,6 s de A**. Con los mismos ocho núcleos y 4 GiB de heap total, cuatro workers de dos núcleos (F) tardaron 10 s más. Con cuatro núcleos en total, la diferencia entre C y D fue de apenas 4 s.

La memoria también influyó. De B a C mantuvimos los cuatro núcleos y duplicamos el heap de cada executor. La escritura temporal de la comprobación de IDs bajó de 4,73 a 1,11 GB y la consulta tardó 30 s menos.

Los seis resultados coincidieron con `local[2]` en los 1.810 grupos. Es una ejecución por configuración en un solo equipo: los contenedores comparten CPU y disco. Estas cifras no predicen cómo escalaría la consulta en máquinas independientes.

### Qué cambia al ajustar el plan de ejecución

¿Compensa guardar en caché los eventos que usan tanto las validaciones como el cruce final? ¿Y enviar a cada executor una copia del catálogo en vez de redistribuir las visitas? Para probarlo usamos siempre los mismos 100 millones de eventos sin sesgo forzado (`hot_share=0`) y la configuración E.

La referencia de esta serie utiliza 128 particiones de *shuffle*, sin caché y con la ejecución adaptativa (AQE) desactivada. Cada fila mide una sesión nueva: lectura de Parquet, validaciones y cálculo, sin arranque ni escritura. Los tiempos son de una ejecución por opción, no promedios.

| Prueba | Opciones tras `--partitions 128` | Lectura y cálculo |
|---|---|---:|
| Referencia | `--no-aqe` | 140,786 s |
| Ejecución adaptativa | Ninguna | 162,515 s |
| Caché de eventos | `--no-aqe --cache` | 168,887 s |
| Cruces sin broadcast | `--no-aqe --join shuffle` | 226,929 s |
| Broadcast solo del catálogo | `--no-aqe --join broadcast` | 179,640 s |
| Agrupar particiones existentes | `--no-aqe --coalesce 128` | 137,412 s |
| Redistribuir por producto | `--no-aqe --repartition 128` | 119,703 s |

**Cómo leer las opciones:** cada fila parte de `--partitions 128`. «Ninguna» significa que no se añade ninguna opción, por lo que AQE queda activo. Las filas no acumulan los ajustes anteriores.

- **AQE y caché**, cada uno frente a la referencia. AQE agrupó 128 tareas en 64 al comprobar los IDs. Con caché, Spark reutilizó los eventos (`InMemoryTableScan`), pero en el cruce final los 2,89 GB de caché estaban en disco. Ninguna opción redujo el tiempo de esta consulta.
- **Estrategia de cruce.** Las dos variantes de `--join` desactivan el broadcast automático. Replicar solo los 500 productos cambió el cruce del catálogo de `SortMergeJoin` a `BroadcastHashJoin` y redujo el tiempo total un 21 %. La referencia ya replicaba el catálogo automáticamente y podía hacerlo con otras tablas pequeñas.
- **Reparto de eventos.** Ambos métodos dejaron 128 particiones. `coalesce` agrupó las existentes sin redistribuir las filas por clave. `repartition` hizo ese trabajo adicional por producto y terminó antes en esta muestra. El resultado depende de cómo se distribuyen las visitas.

#### ¿Cuántas particiones de shuffle convienen?

Aquí solo cambia `--partitions`. Sin AQE ni reparto explícito por producto, Spark lee los mismos Parquet en 1.844 tareas y después reparte las filas para comprobar los IDs.

```mermaid
---
config:
  xyChart:
    height: 240
  themeVariables:
    xyChart:
      backgroundColor: transparent
---
xychart-beta horizontal
    x-axis "Particiones de shuffle" ["8", "32", "128", "256"]
    y-axis "Tiempo de consulta (s)" 0 --> 200
    bar [181.439, 176.671, 140.786, 135.737]
```

<details>
<summary>Ver mediciones por número de particiones</summary>

| Particiones de shuffle | Lectura y cálculo | Escritura temporal al comprobar IDs |
|---:|---:|---:|
| 8 | 181,439 s | 5,66 GB |
| 32 | 176,671 s | 5,55 GB |
| 128 (referencia) | 140,786 s | 0 GB |
| 256 | 135,737 s | 0 GB |

**Particiones de shuffle** indica en cuántas partes se redistribuyen las filas, no cuántos archivos se leen. **Lectura y cálculo** cubre la consulta completa; la **escritura temporal** solo se mide durante la comprobación de IDs.

</details>

Al comprobar los IDs, Spark escribió en disco 5,66 GB con 8 particiones y 5,55 GB con 32. **Con 128 y 256 particiones no necesitó escribir en disco en esa etapa.** Pasar de 128 a 256 ahorró unos cinco segundos en esta ejecución, una diferencia pequeña para elegir un valor por defecto. Los diez Parquet de esta serie coincidieron fila por fila con los 1.810 grupos del resultado original.

<details>
<summary>Prueba inicial: planes con 100.000 eventos</summary>

En la muestra de 100.000 eventos, `--explain` mostró cómo Spark ajustó el plan inicial de Catalyst al conocer el tamaño de los datos. Con AQE, el cruce final pasó de `SortMergeJoin` a `BroadcastHashJoin` y `AQEShuffleRead` mostró particiones agrupadas.

Para observar cada cambio, añadimos estas opciones al comando distribuido de `baseline100k` con `--explain`. La última prueba usa otra muestra, `hot100k`.

| Opciones | Qué se observó en el plan | Spark (s) |
|---|---|---:|
| `--join shuffle --no-aqe` | `SortMergeJoin` sin broadcast automático. | 14,670 |
| `--join broadcast --no-aqe` | `BroadcastHashJoin` al replicar solo el catálogo en los executors. | 14,954 |
| `--cache` | `InMemoryTableScan` al reutilizar los eventos durante la sesión. | 12,463 |
| `--coalesce 1 --partitions 2` | `Coalesce` redujo la entrada a una partición; el shuffle posterior partió de dos. | 12,153 |
| `--repartition 8 --no-aqe` | `hashpartitioning(product_id, 8)` redistribuyó los eventos por producto. | 12,781 |

**Plan** describe cómo Spark ejecutó la operación. **Spark (s)** mide la lectura y el cálculo completos, no solo el paso que aparece en esa fila.

Forzar el broadcast del catálogo no mejoró la primera medición. Tampoco vimos una mejora al guardar los eventos en caché frente a los 11,853 s de la configuración base.

</details>

### Qué pasa cuando casi todas las visitas son al mismo producto

Al repartir por `product_id`, las visitas a un producto siempre van a la misma partición. En la prueba pequeña, una de las ocho particiones recibió las 80.356 visitas al producto más popular. ¿Cuánto cuesta ese desequilibrio (*data skew*) a mayor escala?

Probamos la configuración E con 100 millones de eventos, 10 millones de pedidos y semilla 42. Al subir `hot_share` de 0 a 0.8 y luego a 1, medimos qué porcentaje de filas recibió la mayor partición. La referencia es `hot_share=0`: aquí fijamos 128 particiones por producto y desactivamos AQE, a diferencia de la prueba de escalado.

```mermaid
---
config:
  xyChart:
    height: 240
  themeVariables:
    xyChart:
      backgroundColor: transparent
---
xychart-beta horizontal
    x-axis "Mayor partición" ["2,4 %", "80,2 %", "100 %"]
    y-axis "Tiempo de consulta (s)" 0 --> 400
    bar [121.415, 306.341, 350.725]
```

<details>
<summary>Ver recuentos exactos y tiempos por tarea y consulta</summary>

| `hot_share` | Eventos del producto más popular | Filas en la mayor partición | Tiempo de esa tarea | Consulta completa |
|---:|---:|---:|---:|---:|
| 0 | 205.408 | 2.400.424 | 7,0 s | 121,415 s |
| 0,8 | 80.048.312 | 80.208.432 | 113,0 s | 306,341 s |
| 1 | 100.000.000 | 100.000.000 | 147,0 s | 350,725 s |

- **`hot_share`** es la probabilidad de forzar la selección del primer pedido para una sesión. Con `0.8`, se fuerza esa elección en aproximadamente el 80 % de las sesiones. El porcentaje de eventos puede variar.
- **Eventos del producto más popular** cuenta solo las visitas e interacciones con ese producto. **Filas en la mayor partición** incluye también los eventos de otros productos que hayan llegado a esa partición.
- **Tiempo de esa tarea** mide el procesamiento de la mayor partición tras el primer reparto por producto. **Consulta completa** incluye todas las etapas, con tareas que pueden ejecutarse en paralelo.

</details>

Con `hot_share=0.8`, la partición 83 reunió las visitas al producto 236 y otras 160.120 visitas a productos distintos. Con `hot_share=1`, las otras 127 particiones quedaron vacías. **La consulta tardó 2,89 veces lo que tardó la referencia**: en esa etapa solo un núcleo podía procesar los datos.

El [generador](../src/spark/generate_experiment.py) asigna el primer pedido a una proporción de las sesiones. Por eso también concentra los clientes identificados. Es una ejecución por muestra, no una medición aislada del coste de `repartition`. Comprobamos los grupos de cada resultado por separado, recalculándolos por bloques desde sus Parquet de entrada.

## ES — Recuperación ante fallos

Repetimos la consulta distribuida de un millón de eventos y detuvimos el segundo worker mientras procesaba una tarea. La pérdida del worker afectó también al executor que seguía activo:

1. El driver registró la desconexión del executor 0 (`worker lost ... got disassociated`).
2. El executor 1 intentó leer un bloque de shuffle que estaba en el worker perdido. La lectura falló con `FetchFailed`.
3. Spark reconstruyó los datos intermedios a partir de los Parquet compartidos. Los logs del executor 1 confirmaron que los reintentos `13.1` y `14.1` terminaron correctamente.

**La consulta terminó sin reiniciar el worker.** Tardó 20,850 s frente a 17,912 s sin fallo. Al ordenar y comparar ambos Parquet, coincidieron los 1.800 grupos y el millón de eventos. Los reintentos concretos dependen del momento del fallo.

Esta prueba cubre la pérdida de un proceso. Todos los contenedores comparten equipo y disco; el montaje no ofrece alta disponibilidad ante la pérdida del host, el master o el driver.

## ES — Reproducir las pruebas

Desde la raíz del repositorio, con Docker Compose disponible:

```bash
make spark-up
make spark-ps
make spark-test
```

El [Compose de Spark](../docker-compose.spark.yml) es independiente de PostgreSQL, Kafka y Airflow. La [imagen](../Dockerfile.spark) incluye Python 3.11, Java 17 y las [dependencias de Spark](../requirements-spark.txt). `spark-test` instala pytest en el driver y ejecuta las pruebas con Parquet temporales compartidos.

Comprueba en el [master](http://127.0.0.1:8082) que hay dos workers activos. Durante una consulta abre la [Spark UI](http://127.0.0.1:4040): **Executors** muestra el reparto de tareas y **Jobs → Stages** permite localizar los intercambios de datos. La UI de la aplicación desaparece al cerrar la sesión.

La ruta A requiere datos de silver. Las rutas B y C generan sus propias muestras.

<details>
<summary>A. Ejecutar el análisis sobre silver aprobado</summary>

Sustituye la fecha batch y el lote por una selección aprobada de la misma tienda. Ejecuta los comandos de uno en uno: primero el clúster y después el modo local dentro del mismo contenedor. **La misma selección reemplaza el mismo archivo** si la ejecución termina correctamente.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.run --load-date 2026-12-14 --event-run 2026-01-01:0c6deb85-a7ab-45f9-bc4a-4f8cbbecb4c2 --compare-pandas
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.run --master "local[2]" --load-date 2026-12-14 --event-run 2026-01-01:0c6deb85-a7ab-45f9-bc4a-4f8cbbecb4c2 --compare-pandas
```

Todos leen `/app/data`. Solo el driver escribe en `/app/data/analytics`. En Linux, crea `data/analytics` con permisos de escritura para el usuario del contenedor antes de publicar.

`collect()` devuelve al driver los grupos finales, no todas las visitas. Esto permite a PyArrow publicar un único Parquet con el manifiesto de entradas. Si el resultado creciera hasta una fila por evento o no cupiera en memoria, convendría usar `DataFrame.write.parquet` desde los executors y publicar el conjunto de archivos con un manifiesto propio.

</details>

<details>
<summary>B. Generar muestras y comparar pandas, Spark local y Standalone</summary>

**Si las muestras ya existen, salta al segundo bloque.** El [generador](../src/spark/generate_experiment.py) no sobrescribe directorios. Los valores por defecto son `--seed 42`, `--customers 5000`, `--products 500` y `--orders 25000`. Los pedidos se mantienen en memoria y los eventos se generan en bloques de 50.000.

Cada pedido tiene una línea y un pago; los cancelados tienen pagos fallidos. Una sesión contiene hasta cuatro acciones sobre el mismo producto y puede ser anónima. En `hot100k`, `--hot-share 0.8` concentra aproximadamente el 80 % de las sesiones en un mismo producto. `experiment.json` registra los parámetros, no una aprobación de calidad.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/baseline100k --events 100000
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hot100k --events 100000 --hot-share 0.8
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/million --events 1000000 --orders 100000
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/ten_million --events 10000000 --orders 1000000
```

Compara los dos modos para cada volumen. Para probar las variantes del plan, añade las opciones de la tabla anterior al segundo comando. Para la prueba de sesgo, cambia también `baseline100k` por `hot100k`.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/baseline100k --master "local[2]"
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/baseline100k --explain
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/million --master "local[2]"
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/million
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/ten_million --master "local[2]"
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/ten_million
```

</details>

<details>
<summary>C. Procesar 100 millones de eventos sin cargar la muestra completa en pandas</summary>

Genera la muestra una sola vez. Ejecuta las consultas por separado y compara las huellas SHA-256. Dos resultados pueden sumar 100 millones y repartir los eventos de forma distinta entre categorías.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hundred_million --events 100000000 --orders 10000000
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128 --master "local[2]"
```

</details>

<details>
<summary>Comparar planes con 100 millones de eventos</summary>

Reutiliza la muestra de la ruta C. Arranca la configuración E y ejecuta la referencia:

```bash
make spark-up SPARK_WORKERS=2 SPARK_WORKER_CORES=4 SPARK_EXECUTOR_MEMORY=2g SPARK_WORKER_LIMIT=3g
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --explain --partitions 128 --no-aqe
```

Para cada variante, sustituye `--no-aqe` por las opciones de su fila. Para activar AQE, quita `--no-aqe` sin añadir nada. Para comparar particiones, mantén `--no-aqe` y cambia solo el número tras `--partitions` a 8, 32, 128 o 256. No añadas `--repartition` a esa serie.

Ejecuta una consulta cada vez. Compara los SHA-256 y revisa el plan que imprime `--explain`. Para medir la escritura temporal, suma **Spill (Disk)** en las etapas de la comprobación de IDs de evento, antes de validar las referencias a productos y clientes.

</details>

<details>
<summary>Repetir la prueba de sesgo con 100 millones de eventos</summary>

Reutiliza `hundred_million` de la ruta C. Genera solo las dos muestras que falten y ejecuta las tres consultas por separado. La primera vuelve a medir el caso sin sesgo forzado, esta vez con el mismo reparto por producto que las otras dos.

```bash
make spark-up SPARK_WORKERS=2 SPARK_WORKER_CORES=4 SPARK_EXECUTOR_MEMORY=2g SPARK_WORKER_LIMIT=3g
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hot80_100m --events 100000000 --orders 10000000 --seed 42 --hot-share 0.8
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hot100_100m --events 100000000 --orders 10000000 --seed 42 --hot-share 1
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128 --repartition 128 --no-aqe --explain
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hot80_100m --spark-only --partitions 128 --repartition 128 --no-aqe --explain
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hot100_100m --spark-only --partitions 128 --repartition 128 --no-aqe --explain
```

En **Stages** de la Spark UI, busca la primera etapa que lee los 100 millones de registros del *shuffle* por producto. Ordena las tareas por registros leídos en **Shuffle Read** para identificar la partición más cargada.

</details>

<details>
<summary>Opcional: interrumpir un worker durante la consulta de un millón de eventos</summary>

Repite el comando distribuido de la ruta B para `/experiments/million`, sin `--master`. En otra terminal identifica el segundo worker con `make spark-ps` y comprueba en la UI que su executor tiene una tarea activa. El siguiente comando detiene el contenedor de forma abrupta. Úsalo solo en este entorno y sin otras aplicaciones en ejecución.

```bash
docker stop --timeout 0 retailpulse-spark-spark-worker-2
```

Espera a que termine la consulta. Compara el SHA-256 de los grupos con el de la ejecución sin fallos y vuelve a arrancar el worker:

```bash
docker start retailpulse-spark-spark-worker-2
make spark-ps
```

</details>

### Ajustar recursos o detener el clúster

Para repetir las pruebas de escalado, usa la muestra de 100 millones de la ruta C. Espera a que termine cada consulta antes de cambiar los recursos. Por ejemplo, para probar dos workers con cuatro núcleos y 2 GiB por executor:

```bash
make spark-up SPARK_WORKERS=2 SPARK_WORKER_CORES=4 SPARK_EXECUTOR_MEMORY=2g SPARK_WORKER_LIMIT=3g
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128
```

En cada prueba, el límite del contenedor (`SPARK_WORKER_LIMIT`) deja 1 GiB por encima del heap del executor para el proceso worker y la JVM. El driver mantiene 1 GiB de heap (`SPARK_DRIVER_MEMORY`). Al terminar, `make spark-down` detiene el clúster y conserva el volumen de experimentos.

---

## EN — What changes when the query runs on a cluster

RetailPulse matches product views to earlier payments by the same customer. Running the [prior purchase query](spark_local.md) on two workers raised two questions: **would it finish sooner, and could it finish after losing a worker?**

Up to ten million events, pandas was faster. At one hundred million, **both Spark modes finished in about six and a half minutes**, while the pandas reference exceeded its memory budget. In a separate test, Spark completed the query even after losing a worker.

## EN — One query, two execution modes

In `local[2]`, Spark uses two threads in one process. In [Standalone client mode](https://spark.apache.org/docs/4.3.0/spark-standalone.html), the master allocates resources and the driver, in its own container, schedules tasks on executors across two workers. Both modes run the [same transformation](../src/spark/purchase_activity.py).

There are two entry points, depending on what you want to check:

| Entry point | Inputs | Output |
|---|---|---|
| [RetailPulse analysis](../src/spark/run.py) | An approved batch snapshot and event runs from silver. | A summary with its input manifest in `data/analytics/purchase_activity/`. |
| [Experiments](../src/spark/benchmark.py) | Parquet files generated directly in the `/experiments` volume, bypassing PostgreSQL and Kafka. | One Parquet file per run, timings and an optional pandas comparison. Nothing is published to the lake. |

We first checked the calculation on silver: 10,000 orders, 18,823 lines and 20 events. Both Spark modes and pandas agreed on all 11 groups. We then increased the volume using experimental data.

## EN — Performance comparison

Up to 10 million events, both Spark modes matched pandas in every group. At **100 million**, we sorted and compared the two Spark Parquet outputs directly: all 1,810 groups matched and `event_count` summed to 100,000,000. The six-second difference between modes is small for a single run of each.

| Events | Spark mode | Groups | pandas (s) | Spark startup (s) | Spark (s) | Write (s) |
|---:|---|---:|---:|---:|---:|---:|
| 100,000 | `local[2]` | 1,796 | 0.154 | 3.875 | 5.228 | 0.003 |
| 100,000 | Standalone | 1,796 | 0.155 | 4.266 | 11.853 | 0.003 |
| 1,000,000 | `local[2]` | 1,800 | 1.093 | 3.715 | 8.417 | 0.008 |
| 1,000,000 | Standalone | 1,800 | 1.018 | 4.242 | 17.912 | 0.007 |
| 10,000,000 | `local[2]` | 1,803 | 17.865 | 4.000 | 39.618 | 0.009 |
| 10,000,000 | Standalone | 1,803 | 17.788 | 4.035 | 55.835 | 0.010 |
| 100,000,000 | Standalone | 1,810 | — | 4.332 | 394.613 | 0.010 |
| 100,000,000 | `local[2]` | 1,810 | — | 3.911 | 388.650 | 0.012 |

<details>
<summary>How to read this table</summary>

- **Events** is the number of input rows. **Groups** is the number of summary rows: one for each combination of UTC date, category, event type and purchase history. For example, three anonymous product views in the same category on the same day form one group with `event_count = 3`.
- **Spark mode** shows whether the query ran in `local[2]` or on the Standalone cluster.
- **pandas (s)** and **Spark (s)** measure Parquet reads, data checks and computation in seconds. Use these two columns to compare engines.
- **Spark startup (s)** measures session creation. **Write (s)** measures conversion of the summary to a PyArrow table and writing it to Parquet. Both are timed separately.

</details>

**Why pandas shows “—”.** The [reference implementation](../src/spark/pandas_reference.py) loads all events into memory. In a separate run with 100 million events, Docker stopped the container when it reached its 8 GiB limit with swap disabled. There is no comparable time, and we did not test a chunked pandas implementation.

With **100 million events and 10 million orders**, the six Parquet files occupied 2.22 GB. While checking event IDs, Spark wrote intermediate data to disk to free up memory (*Disk Spill* in the Spark UI): 4.73 GB locally and 1.30 GB in Standalone. Both local threads shared a 1 GiB heap, while each executor on the cluster had 1 GiB.

<details>
<summary>Test conditions and result verification</summary>

- **Hardware:** Intel i7-12700KF, Docker Desktop running Linux with 15.5 GiB available. Both modes used the same image. In this table, Standalone uses two workers with one core and 1 GiB per executor. Neither pandas nor the local driver had that CPU limit.
- **Configuration:** 8 initial shuffle partitions up to 10 million events and 128 at 100 million. This gives each task a smaller share of the data when Spark redistributes it. Adaptive Query Execution (AQE) stays enabled and `spark.sql.files.maxPartitionBytes=1m`.
- **Order:** each row represents a fresh Spark session. Up to 10 million events, pandas runs first. Caching and execution order can affect measurements. Startup excludes building the Docker image.
- **Execution:** Spark uses lazy evaluation. Actions such as `take(1)` and `collect()` trigger execution. Forcing an extra action to isolate reading would change the experiment.
- **Verification:** before writing `result-*.parquet`, the benchmark checks that the sum of `event_count` matches the generated volume. By default, it also compares every group with pandas. With `--spark-only`, it skips that comparison and prints the SHA-256 digest of the sorted groups to compare runs.

</details>

### How resource allocation affects runtime

We ran the same 100 million events again. Each label shows the configuration, **workers × cores per worker** and heap per executor. For example, **E · 2×4 · 2 GiB** means two four-core workers, each running one executor with 2 GiB of heap.

```mermaid
---
config:
  xyChart:
    height: 280
  themeVariables:
    xyChart:
      backgroundColor: transparent
---
xychart-beta horizontal
    x-axis ["A · 2×1 · 1 GiB", "B · 2×2 · 1 GiB", "C · 2×2 · 2 GiB", "D · 4×1 · 1 GiB", "E · 2×4 · 2 GiB", "F · 4×2 · 1 GiB"]
    y-axis "Query time (s)" 0 --> 400
    bar [394.613, 259.610, 229.445, 233.246, 159.186, 169.446]
```

<details>
<summary>View timings, speedup and memory</summary>

| Test | Workers × cores | Heap / executor | Limit / worker | ID spill | Time | Speedup |
|---|---:|---:|---:|---:|---:|---:|
| A | 2 × 1 | 1 GiB | 2 GiB | 1.30 GB | 394.613 s | 1.00× |
| B | 2 × 2 | 1 GiB | 2 GiB | 4.73 GB | 259.610 s | 1.52× |
| C | 2 × 2 | 2 GiB | 3 GiB | 1.11 GB | 229.445 s | 1.72× |
| D | 4 × 1 | 1 GiB | 2 GiB | 1.30 GB | 233.246 s | 1.69× |
| E | 2 × 4 | 2 GiB | 3 GiB | 1.13 GB | 159.186 s | 2.48× |
| F | 4 × 2 | 1 GiB | 2 GiB | 4.74 GB | 169.446 s | 2.33× |

- **Heap / executor** is the JVM heap allocated to each executor. **Limit / worker** caps memory for the entire container, which also runs the worker process.
- **ID spill** measures temporary data written to disk during the event ID check, not the size of the result.
- **Time** includes reading and computation. **Speedup** is the time for A divided by the time for each run. For E: 394.613 / 159.186 ≈ 2.48×.

</details>

**E was the fastest configuration: 159.2 s compared with 394.6 s for A**. With the same eight cores and 4 GiB of total heap, four two-core workers (F) took 10 s longer. With four cores in total, C and D differed by only 4 s.

Memory also mattered. From B to C we kept four cores and doubled each executor's heap. Temporary disk writes during the ID check fell from 4.73 to 1.11 GB, and the query finished 30 s sooner.

All six outputs matched `local[2]` across all 1,810 groups. Each configuration ran once on one machine, with containers sharing CPU and disk. These figures do not predict how the query would scale across separate machines.

### How execution settings affect the query

Is it worth caching the events used by both the checks and the final join? What about sending each executor a copy of the catalog instead of redistributing the visits? We tested both on the same 100 million events with no forced skew (`hot_share=0`) and configuration E.

The baseline for this series uses 128 shuffle partitions, no caching and Adaptive Query Execution (AQE) disabled. Each row measures a fresh session: Parquet reads, checks and computation, excluding startup and writing. Each option ran once; these times are not averages.

| Test | Options after `--partitions 128` | Read and compute |
|---|---|---:|
| Baseline | `--no-aqe` | 140.786 s |
| Adaptive execution | None | 162.515 s |
| Cache events | `--no-aqe --cache` | 168.887 s |
| Joins without broadcast | `--no-aqe --join shuffle` | 226.929 s |
| Broadcast the catalog only | `--no-aqe --join broadcast` | 179.640 s |
| Combine existing partitions | `--no-aqe --coalesce 128` | 137.412 s |
| Redistribute by product | `--no-aqe --repartition 128` | 119.703 s |

**How to read the options:** each row starts with `--partitions 128`. “None” means no additional options, so AQE stays enabled. Settings do not carry over from previous rows.

- **AQE and caching**, each compared with the baseline. AQE reduced 128 tasks to 64 during the ID check. With caching, Spark reused events (`InMemoryTableScan`), but all 2.89 GB of cached data was on disk during the final join. Neither option reduced runtime for this query.
- **Join strategy.** Both `--join` variants disable automatic broadcast. Replicating only the 500 products changed the catalog join from `SortMergeJoin` to `BroadcastHashJoin` and cut total runtime by 21%. The baseline already broadcast the catalog automatically and could do so for other small tables.
- **Event partitioning.** Both methods produced 128 partitions. `coalesce` combined existing partitions without redistributing rows by key. `repartition` did that extra work by product and finished sooner on this sample. The result depends on how visits are distributed.

#### How many shuffle partitions?

Only `--partitions` changes here. With AQE off and no explicit repartitioning by product, Spark reads the same Parquet files in 1,844 tasks and then redistributes the rows to check event IDs.

```mermaid
---
config:
  xyChart:
    height: 240
  themeVariables:
    xyChart:
      backgroundColor: transparent
---
xychart-beta horizontal
    x-axis "Shuffle partitions" ["8", "32", "128", "256"]
    y-axis "Query time (s)" 0 --> 200
    bar [181.439, 176.671, 140.786, 135.737]
```

<details>
<summary>View measurements by partition count</summary>

| Shuffle partitions | Read and compute | Disk spill during ID checks |
|---:|---:|---:|
| 8 | 181.439 s | 5.66 GB |
| 32 | 176.671 s | 5.55 GB |
| 128 (baseline) | 140.786 s | 0 GB |
| 256 | 135.737 s | 0 GB |

**Shuffle partitions** tells you how many partitions Spark redistributes rows into, not how many files it reads. **Read and compute** covers the full query; **disk spill** is measured only during the ID check.

</details>

During the ID check, Spark spilled 5.66 GB to disk with 8 partitions and 5.55 GB with 32. **With 128 and 256 partitions, that stage had no disk spill.** Moving from 128 to 256 saved about five seconds in this run, a small difference on which to base a default. All ten Parquet outputs in this series matched the original 1,810 groups row by row.

<details>
<summary>Initial test: plans with 100,000 events</summary>

On the 100,000-event sample, `--explain` showed how Spark adjusted the initial Catalyst plan once actual data sizes became available. With AQE, the final join switched from `SortMergeJoin` to `BroadcastHashJoin`, and `AQEShuffleRead` showed coalesced partitions.

We added the following options to the distributed `baseline100k` command with `--explain`. The last test uses a different sample, `hot100k`.

| Options | Observed plan | Spark (s) |
|---|---|---:|
| `--join shuffle --no-aqe` | `SortMergeJoin` with automatic broadcast disabled. | 14.670 |
| `--join broadcast --no-aqe` | `BroadcastHashJoin` with only the catalog replicated across executors. | 14.954 |
| `--cache` | `InMemoryTableScan` when reusing events within the session. | 12.463 |
| `--coalesce 1 --partitions 2` | `Coalesce` reduced input to one partition; the following shuffle started with two. | 12.153 |
| `--repartition 8 --no-aqe` | `hashpartitioning(product_id, 8)` redistributed events by product. | 12.781 |

**Observed plan** describes how Spark executed the operation. **Spark (s)** covers the entire read and computation, not just the step shown in that row.

Forcing a catalog broadcast did not improve on the first timing. Caching events did not improve on the 11.853 s baseline either.

</details>

### What happens when almost every visit is for the same product?

Partitioning by `product_id` sends all visits to the same product to one partition. In the small test, one of eight partitions received all 80,356 visits to the most popular product. How much does that imbalance (*data skew*) cost at scale?

We used configuration E with 100 million events, 10 million orders and seed 42. As we raised `hot_share` from 0 to 0.8 and then to 1, we measured the share of rows in the largest partition. The baseline is `hot_share=0`: unlike the scaling test, these runs used 128 explicit product partitions with AQE disabled.

```mermaid
---
config:
  xyChart:
    height: 240
  themeVariables:
    xyChart:
      backgroundColor: transparent
---
xychart-beta horizontal
    x-axis "Largest partition" ["2.4%", "80.2%", "100%"]
    y-axis "Query time (s)" 0 --> 400
    bar [121.415, 306.341, 350.725]
```

<details>
<summary>View exact counts, task times and query times</summary>

| `hot_share` | Events for the top product | Rows in the largest partition | Time for that task | Full query |
|---:|---:|---:|---:|---:|
| 0 | 205,408 | 2,400,424 | 7.0 s | 121.415 s |
| 0.8 | 80,048,312 | 80,208,432 | 113.0 s | 306.341 s |
| 1 | 100,000,000 | 100,000,000 | 147.0 s | 350.725 s |

- **`hot_share`** is the probability of forcing a session to use the first order. A value of `0.8` targets about 80% of sessions, not exactly 80% of events.
- **Events for the top product** counts only interactions with that product. **Rows in the largest partition** also counts any events for other products assigned to the same partition.
- **Time for that task** measures processing of the largest partition after the first product shuffle. **Full query** includes all stages, with tasks that can run in parallel.

</details>

At `hot_share=0.8`, partition 83 contained visits to product 236 plus 160,120 visits to other products. At `hot_share=1`, the other 127 partitions were empty. **The query took 2.89 times as long as the baseline**: only one core could process data in that stage.

The [generator](../src/spark/generate_experiment.py) assigns the first order to a share of sessions, so it also concentrates identified customers. Each sample ran once. This does not isolate the cost of `repartition`. We checked each result independently by recomputing its groups in batches from its input Parquet files.

## EN — Failure recovery

We repeated the distributed query on one million events and stopped the second worker during an active task. Losing the worker also affected the surviving executor:

1. The driver logged the loss of executor 0 (`worker lost ... got disassociated`).
2. Executor 1 tried to read a shuffle block stored on the lost worker. The fetch failed with `FetchFailed`.
3. Spark rebuilt the intermediate data from shared Parquet files. Executor 1 logs confirmed that stage retries `13.1` and `14.1` both succeeded.

**The query finished without restarting the worker.** It took 20.850 s versus 17.912 s without a failure. Sorting and comparing both Parquet outputs confirmed that all 1,800 groups and one million events matched. The exact retries depend on when the worker stops.

This test covers process loss. All containers share one host and disk. The setup does not provide high availability if the host, master or driver fails.

## EN — Reproduce the tests

From the repository root with Docker Compose available:

```bash
make spark-up
make spark-ps
make spark-test
```

The [Spark Compose project](../docker-compose.spark.yml) runs independently of PostgreSQL, Kafka and Airflow. The [image](../Dockerfile.spark) includes Python 3.11, Java 17 and the [Spark dependencies](../requirements-spark.txt). `spark-test` installs pytest on the driver and runs the tests with shared temporary Parquet files.

Check the [master](http://127.0.0.1:8082) for two active workers. During a query, open the [Spark UI](http://127.0.0.1:4040): **Executors** shows task distribution and **Jobs → Stages** helps locate shuffles. The application UI disappears when the session closes.

Path A requires silver data. Paths B and C generate their own samples.

<details>
<summary>A. Run the analysis on approved silver data</summary>

Replace the batch date and event run with an approved selection from the same store. Run the commands one at a time: first on the cluster, then locally inside the same container. **The same selection replaces the same file** on success.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.run --load-date 2026-12-14 --event-run 2026-01-01:0c6deb85-a7ab-45f9-bc4a-4f8cbbecb4c2 --compare-pandas
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.run --master "local[2]" --load-date 2026-12-14 --event-run 2026-01-01:0c6deb85-a7ab-45f9-bc4a-4f8cbbecb4c2 --compare-pandas
```

All processes read `/app/data`. Only the driver writes to `/app/data/analytics`. On Linux, create `data/analytics` with write permissions for the container user before publishing.

`collect()` returns the final groups to the driver, not every visit. This lets PyArrow publish a single Parquet file containing the input manifest. If the output grew to a row per event or outgrew driver memory, use `DataFrame.write.parquet` from executors and publish the resulting files with a separate manifest.

</details>

<details>
<summary>B. Generate samples and compare pandas, local Spark and Standalone</summary>

**If the samples already exist, skip to the second block.** The [generator](../src/spark/generate_experiment.py) never overwrites directories. Defaults are `--seed 42`, `--customers 5000`, `--products 500` and `--orders 25000`. Orders stay in memory and events are generated in chunks of 50,000.

Each order has one item and one payment. Cancelled orders have failed payments. Sessions contain up to four actions on the same product and may be anonymous. In `hot100k`, `--hot-share 0.8` concentrates about 80% of sessions on one product. `experiment.json` records parameters, not quality approval.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/baseline100k --events 100000
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hot100k --events 100000 --hot-share 0.8
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/million --events 1000000 --orders 100000
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/ten_million --events 10000000 --orders 1000000
```

Compare both modes at each volume. To test plan variants, append the options from the table above to the second command. For the skew test, also replace `baseline100k` with `hot100k`.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/baseline100k --master "local[2]"
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/baseline100k --explain
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/million --master "local[2]"
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/million
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/ten_million --master "local[2]"
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/ten_million
```

</details>

<details>
<summary>C. Process 100 million events without loading the entire dataset into pandas</summary>

Generate the sample once. Run the queries separately and compare the SHA-256 digests. Two results can add up to 100 million while assigning events to different categories.

```bash
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hundred_million --events 100000000 --orders 10000000
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128 --master "local[2]"
```

</details>

<details>
<summary>Compare query plans on 100 million events</summary>

Reuse the sample from path C. Start configuration E and run the baseline:

```bash
make spark-up SPARK_WORKERS=2 SPARK_WORKER_CORES=4 SPARK_EXECUTOR_MEMORY=2g SPARK_WORKER_LIMIT=3g
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --explain --partitions 128 --no-aqe
```

For each variant, replace `--no-aqe` with the options in its row. To enable AQE, simply remove `--no-aqe`. For the partition comparison, keep `--no-aqe` and change only the number after `--partitions` to 8, 32, 128 or 256. Do not add `--repartition` to this series.

Run one query at a time. Compare SHA-256 digests and inspect the plan printed by `--explain`. To measure disk spill, sum **Spill (Disk)** across the event ID check stages, before checking product and customer references.

</details>

<details>
<summary>Repeat the skew test with 100 million events</summary>

Reuse `hundred_million` from path C. Generate the two other samples only if missing and run each query separately. The first command after generation measures the baseline again, this time with the same product partitioning as the two skewed samples.

```bash
make spark-up SPARK_WORKERS=2 SPARK_WORKER_CORES=4 SPARK_EXECUTOR_MEMORY=2g SPARK_WORKER_LIMIT=3g
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hot80_100m --events 100000000 --orders 10000000 --seed 42 --hot-share 0.8
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.generate_experiment /experiments/hot100_100m --events 100000000 --orders 10000000 --seed 42 --hot-share 1
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128 --repartition 128 --no-aqe --explain
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hot80_100m --spark-only --partitions 128 --repartition 128 --no-aqe --explain
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hot100_100m --spark-only --partitions 128 --repartition 128 --no-aqe --explain
```

In the Spark UI, open **Stages** and find the first stage that reads all 100 million records from the product shuffle. Sort its tasks by **Shuffle Read** records to find the busiest partition.

</details>

<details>
<summary>Optional: stop a worker during the one-million-event query</summary>

Repeat the distributed command from path B for `/experiments/million`, without `--master`. In a second terminal, identify the second worker with `make spark-ps` and check the UI for an active task on its executor. The following command stops the container abruptly. Use it only in this environment with no other applications running.

```bash
docker stop --timeout 0 retailpulse-spark-spark-worker-2
```

Wait for the query to finish. Compare the SHA-256 digest of the groups with the failure-free run, then restart the worker:

```bash
docker start retailpulse-spark-spark-worker-2
make spark-ps
```

</details>

### Adjust resources or stop the cluster

To repeat the scaling tests, use the 100-million-event sample from path C. Wait for each query to finish before changing resources. For example, to try two workers with four cores and 2 GiB per executor:

```bash
make spark-up SPARK_WORKERS=2 SPARK_WORKER_CORES=4 SPARK_EXECUTOR_MEMORY=2g SPARK_WORKER_LIMIT=3g
docker compose -f docker-compose.spark.yml exec spark-driver python -m src.spark.benchmark /experiments/hundred_million --spark-only --partitions 128
```

In each test, the container limit (`SPARK_WORKER_LIMIT`) leaves 1 GiB above the executor heap for the worker process and JVM overhead. The driver heap (`SPARK_DRIVER_MEMORY`) stays at 1 GiB. When finished, `make spark-down` stops the cluster and keeps the experiments volume.
