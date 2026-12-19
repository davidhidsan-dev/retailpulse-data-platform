from collections.abc import Sequence

import pandas as pd

from src.spark.inputs import BATCH_COLUMNS, EVENT_COLUMNS, ParquetInput


def summarize_pandas(files: Sequence[ParquetInput]) -> pd.DataFrame:
    tables = {f.table: pd.read_parquet(f.path, columns=BATCH_COLUMNS[f.table])
              for f in files if f.table in BATCH_COLUMNS}
    events = pd.concat([pd.read_parquet(f.path, columns=EVENT_COLUMNS)
                        for f in files if f.table == "web_events"]).drop_duplicates()
    if events.event_id.duplicated().any():
        raise ValueError("Conflicting payloads for the same event_id")
    for key, dimension in [("product_id", "products"), ("customer_id", "customers")]:
        if not events[key].dropna().isin(tables[dimension][key]).all():
            raise ValueError(f"Unknown event {key}")
    purchases = (tables["orders"].query("order_status == 'completed'")
                 .merge(tables["payments"].query("payment_status == 'paid'"), on="order_id")
                 .merge(tables["order_items"], on="order_id")
                 .groupby(["customer_id", "product_id"], as_index=False).payment_date.min())
    classified = (events.merge(tables["products"], on="product_id")
                  .merge(purchases, on=["customer_id", "product_id"], how="left"))
    classified["event_date"] = pd.to_datetime(classified.occurred_at, utc=True).dt.date
    classified["purchase_history"] = "no_prior_purchase"
    prior = pd.to_datetime(classified.payment_date, utc=True) < pd.to_datetime(classified.occurred_at, utc=True)
    classified.loc[prior, "purchase_history"] = "prior_purchase"
    classified.loc[classified.customer_id.isna(), "purchase_history"] = "anonymous"
    return (classified.groupby(["event_date", "category", "event_type", "purchase_history"])
            .size().reset_index(name="event_count"))
