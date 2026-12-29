# RetailPulse — E-commerce Data Engineering Platform

![CI](https://github.com/davidhidsan-dev/retailpulse-data-platform/actions/workflows/ci.yml/badge.svg)

[English version](README_EN.md)

**[Última versión publicada: v2.2](https://github.com/davidhidsan-dev/retailpulse-data-platform/releases/tag/v2.2)** · [v2.3 en revisión: Delta Lake](docs/delta_lake.md) · [Arquitectura](docs/architecture.md) · [Guía de ejecución](docs/runbook.md)

RetailPulse es una **plataforma de Data Engineering de extremo a extremo** para comercio electrónico. Combina la ingesta por lotes (*batch*) de datos transaccionales con la captura de eventos web en *streaming*. Valida ambos flujos y los transforma en modelos analíticos para estudiar las ventas y la navegación.

El proyecto se ejecuta en local con datos sintéticos. Python genera una tienda con 2.000 clientes, 300 productos y 10.000 pedidos por defecto. Los eventos web utilizan clientes y productos de esa misma tienda y también admiten visitantes anónimos.

## Qué se puede analizar

| Pregunta | Dónde encontrar la respuesta |
|---|---|
| ¿Qué productos incluye un pedido y qué importe corresponde a cada línea? | `fact_sales` en el [warehouse de PostgreSQL y dbt](docs/warehouse_model.md). |
| ¿Cuántas sesiones incluyen al menos una acción de añadir al carrito? | `fact_web_sessions`, a partir de los [eventos de Kafka](docs/streaming.md). |
| Cuando alguien consulta un producto, ¿ya lo había comprado? | [PySpark](docs/spark_local.md) cruza los eventos con los pagos anteriores del mismo cliente y producto. |
| ¿Cómo cambió el informe al incorporar otro lote de visitas? | [Delta Lake](docs/delta_lake.md) permite comparar dos versiones de la tabla Gold. |

Por ejemplo, si un cliente compra dos veces el mismo libro y después vuelve a consultar su ficha, el resultado es **una visita con compra previa**. El análisis cuenta eventos, no combinaciones de visitas y pedidos.

Con **100 millones de eventos sintéticos**, Spark en local y [Spark Standalone](docs/spark_standalone.md) produjeron el mismo resumen. En otra prueba, con un millón de eventos, detuvimos un worker en plena ejecución. El otro completó la consulta sin que cambiara el resultado.

## Stack tecnológico

| Tecnología | Responsabilidad en RetailPulse |
|---|---|
| PostgreSQL | Almacena las seis tablas de la tienda y el warehouse en esquemas separados. |
| Apache Kafka | Distribuye eventos web por sesión y conserva los mensajes no procesables en una cola aparte (DLQ). |
| Python y pandas | Extraen los datos, aplican las reglas de calidad y registran los rechazos y sus motivos. |
| Parquet y PyArrow | Conservan los tipos en el lake local: `bronze` guarda los datos sin validar y `silver` los aprobados. |
| SQL y dbt | Construyen y prueban las dimensiones y tablas de hechos del warehouse. |
| Apache Spark (PySpark) | Cruza visitas y pagos directamente desde `silver`, sin pasar por el warehouse. |
| Delta Lake | Publica el resumen en Gold en una sola transacción y conserva el historial de cambios. |
| Apache Airflow | Orquesta el batch y permite revisar los logs y reintentos de cada tarea. |
| Docker Compose | Levanta PostgreSQL, Airflow y los clústeres locales de Kafka y Spark. |
| pytest y GitHub Actions | pytest comprueba el comportamiento del pipeline. GitHub Actions ejecuta las pruebas y audita las dependencias. |

## Primera ejecución

Necesitas Python 3.11, Docker Compose y Make. Sigue la [preparación inicial](docs/runbook.md) para crear el entorno, configurar `.env` y preparar el perfil de dbt. Desde la raíz del proyecto:

```bash
make up
make ps
```

Cuando PostgreSQL aparezca como `healthy`, ejecuta el batch. La fecha es una etiqueta de carga de ejemplo. **`make seed-db` reemplaza las seis tablas de la tienda simulada**; utiliza una base de datos de demostración.

```bash
make init-db
make seed-db
make ingest-lake LOAD_DATE=2026-01-01
make quality LOAD_DATE=2026-01-01
make load-warehouse LOAD_DATE=2026-01-01
make dbt-run
make dbt-test
```

Al terminar, comprueba los resultados de `dbt-test` y consulta `analytics.fact_sales` en PostgreSQL. Los modelos web pueden estar vacíos hasta que se carguen eventos.

- **Añadir navegación:** continúa con la [demo de 20 eventos](docs/streaming.md). Para repetir un lote existente, reutiliza su `run_id` sin volver a publicarlo.
- **Cruzar navegación y compras:** el [ejemplo con PySpark](docs/spark_local.md) incluye el entorno independiente con Java 17, el resultado esperado y la comparación con pandas.
- **Comprobar rechazos:** la [demo de calidad](docs/data_quality.md) introduce errores controlados sin modificar la partición de origen.

## Ejecución y trazabilidad

El DAG de Airflow coordina las siete tareas del batch. Kafka y Spark se ejecutan por separado.

![DAG de RetailPulse en Airflow](dashboards/screenshots/airflow_dag.png)

El linaje de dbt muestra de qué fuentes y vistas depende cada modelo. El resumen de Spark no aparece en este gráfico porque lee silver directamente.

![Linaje de RetailPulse en dbt](dashboards/screenshots/dbt_lineage.png)

[GitHub Actions](.github/workflows/ci.yml) ejecuta pytest, una integración con PostgreSQL y `dbt build`, pruebas de Spark y auditorías de dependencias. La prueba de la cola de mensajes no procesables (DLQ) requiere los tres brokers Kafka locales.

## Guía de lectura

- **Origen:** [modelo de la tienda](docs/source_model.md), [ingesta](docs/ingestion.md) y [diccionario de datos](docs/data_dictionary.md).
- **Operación:** [Airflow](docs/orchestration.md), [reejecuciones e idempotencia](docs/idempotency.md) y [runbook](docs/runbook.md).
- **Diseño:** [decisiones técnicas](docs/technical_decisions.md) y [limitaciones](docs/limitations.md). Los resultados describen la simulación, no el comportamiento de una empresa real.

El proyecto se ha desarrollado con apoyo de Codex para contrastar alternativas, depurar errores y revisar código y documentación.
