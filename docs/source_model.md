# Source Model / Modelo Fuente

## ES — Cómo se registra una compra

El cliente 7 hace el pedido 105: un libro (producto 42) por 20 € y una lámpara (producto 56) por 10 €. Paga los 30 € en una sola operación. ¿Por qué guardar la compra en tres tablas?

- `orders` identifica al cliente y registra la fecha y el estado del pedido. Hay **una cabecera**.
- `order_items` guarda la cantidad y el precio de cada producto. Hay **dos líneas** con el mismo `order_id`.
- `payments` registra **un pago** de 30 €. Su fecha puede ser posterior a la del pedido.

Así se puede recuperar el importe de cada línea sin repetir el pago. Los números del ejemplo son ilustrativos. El [esquema SQL](../sql/source_schema.sql) define las tablas y sus restricciones.

## ES — Tablas fuente

| Tabla | Propósito | Clave primaria | Claves foráneas |
|---|---|---|---|
| `customers` | Clientes, localización y segmento sintético | `customer_id` | — |
| `products` | Catálogo, SKU y precio vigente | `product_id` | — |
| `inventory` | Stock y umbral de reposición | `product_id` | `product_id → products.product_id` |
| `orders` | Cabecera, fecha y estado del pedido | `order_id` | `customer_id → customers.customer_id` |
| `order_items` | Productos comprados, cantidades y precio vendido | `order_item_id` | `order_id → orders.order_id`; `product_id → products.product_id` |
| `payments` | Pago y estado asociado al pedido | `payment_id` | `order_id → orders.order_id` |

## ES — Relaciones

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : places
    PRODUCTS ||--|| INVENTORY : has
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : appears_in
    ORDERS ||--|| PAYMENTS : has
```

## ES — Identificadores y reglas de la simulación

Las relaciones usan los IDs de la tabla anterior. Dos clientes pueden llamarse igual y un producto puede cambiar de nombre. El email y el SKU son únicos, pero identifican un contacto y una referencia comercial respectivamente. Para unir la línea del libro con el catálogo se utiliza `product_id = 42`, no el SKU ni el nombre.

El [generador](../src/synthetic_data/generate_retail_data.py) crea por defecto 2.000 clientes, 300 productos y 10.000 pedidos con la semilla 42. Toma el 1 de enero de 2026 a las 00:00 UTC como referencia. El 20 % del catálogo está disponible desde el inicio; los demás productos se incorporan después. Cada pedido solo incluye productos disponibles en su fecha. Las variantes ajustan el precio base con un multiplicador.

El diagrama representa la tienda generada. La base de datos permite **como máximo** un pago por pedido mediante `UNIQUE` y una fila de inventario por producto mediante la clave primaria. Es el generador el que proporciona un pago por pedido, al menos una línea y una fila de inventario incluso cuando el stock es cero.

`make seed-db` reemplaza las seis tablas en una [transacción](../src/utils/database.py). La misma semilla y configuración permiten reproducir la tienda. Si cambian, no mezcles sus IDs con [eventos de otra simulación](idempotency.md).

## ES — Segmento sintético de comportamiento

`synthetic_behavior_segment` es una etiqueta creada por el generador para simular patrones de recencia, frecuencia y valor.

Valores:

- `high_value`
- `frequent`
- `occasional`
- `inactive`
- `new`

La etiqueta explica cómo se simuló la actividad. No es un segmento observado ni debe usarse como variable de entrada u objetivo de un modelo. El [análisis con Spark](spark_local.md) busca compras anteriores en los pagos, no en esta etiqueta.

## ES — Limitaciones

- Los datos son sintéticos y no representan una distribución comercial real.
- Los catálogos de productos, países y ciudades son controlados.
- No se modelan promociones, impuestos, envíos ni devoluciones parciales.
- No hay histórico de cambios de precio.
- No se simulan movimientos de inventario por cada pedido.
- El objetivo es crear una fuente reproducible para el pipeline, no una simulación completa de un ERP.

---

## EN — How a purchase is recorded

Customer 7 places order 105 for a €20 book (product 42) and a €10 lamp (product 56), then pays €30 in one transaction. Why store the purchase in three tables?

- `orders` identifies the customer and records the order date and status. There is **one header**.
- `order_items` records quantity and price for each product. There are **two lines** with the same `order_id`.
- `payments` records **one payment** of €30. The payment may occur after the order was placed.

This keeps individual line amounts separate from the payment. The numbers are illustrative. The [SQL schema](../sql/source_schema.sql) defines the tables and their constraints.

## EN — Source tables

| Table | Purpose | Primary key | Foreign keys |
|---|---|---|---|
| `customers` | Customers, location and synthetic segment | `customer_id` | — |
| `products` | Catalog, SKU and current price | `product_id` | — |
| `inventory` | Stock and reorder threshold | `product_id` | `product_id → products.product_id` |
| `orders` | Order header, date and status | `order_id` | `customer_id → customers.customer_id` |
| `order_items` | Purchased products, quantities and sold price | `order_item_id` | `order_id → orders.order_id`; `product_id → products.product_id` |
| `payments` | Payment and order payment status | `payment_id` | `order_id → orders.order_id` |

## EN — Relationships

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : places
    PRODUCTS ||--|| INVENTORY : has
    ORDERS ||--|{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : appears_in
    ORDERS ||--|| PAYMENTS : has
```

## EN — Identifiers and simulation rules

Relationships use the IDs in the table above. Customers may share a name and products can be renamed. Email and SKU are unique, but represent a contact address and a commercial reference respectively. To join the book line to the catalog, use `product_id = 42`, not the SKU or name.

By default, the [generator](../src/synthetic_data/generate_retail_data.py) creates 2,000 customers, 300 products and 10,000 orders with seed 42. Its reference time is January 1, 2026 at 00:00 UTC. The first 20% of the catalog is available at the start; the rest arrives later. Orders only contain products available on the order date. Product variants apply a multiplier to the base price.

The diagram describes the generated store. The database allows **at most** one payment per order through `UNIQUE` and one inventory row per product through its primary key. The generator supplies one payment and at least one line per order, and an inventory row even for products with zero stock.

`make seed-db` replaces all six tables in [one transaction](../src/utils/database.py). Using the same seed and configuration reproduces the store. If they change, do not mix the new IDs with [events from another simulation](idempotency.md).

## EN — Synthetic behavior segment

`synthetic_behavior_segment` is a generator label used to simulate recency, frequency and value patterns.

Values:

- `high_value`
- `frequent`
- `occasional`
- `inactive`
- `new`

The label explains how activity was simulated. It is not an observed segment and must not be used as a model feature or target. The [Spark analysis](spark_local.md) looks for prior purchases in payments, not in this label.

## EN — Limitations

- The data is synthetic and does not represent a real commercial distribution.
- Product, country and city catalogs are controlled.
- Promotions, taxes, shipping and partial returns are not modeled.
- There is no historical price-change model.
- Inventory movements caused by each order are not simulated.
- The goal is to create a reproducible pipeline source, not a full ERP simulation.
