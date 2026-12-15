
import csv
from datetime import datetime
from pathlib import Path

from sqlalchemy import text

from ingestion.config import engine, PROJECT_ROOT


CSV_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "olist"
    / "olist_orders_dataset.csv"
)

BATCH_SIZE = 1000

REQUIRED_COLUMNS = {
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
}

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    order_status VARCHAR(30) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    source_file VARCHAR(255) NOT NULL,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""

INSERT_SQL = text("""
INSERT INTO raw.orders (
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    source_file
)
VALUES (
    :order_id,
    :customer_id,
    :order_status,
    :order_purchase_timestamp,
    :order_approved_at,
    :order_delivered_carrier_date,
    :order_delivered_customer_date,
    :order_estimated_delivery_date,
    :source_file
)
ON DUPLICATE KEY UPDATE order_id = order_id;
""")


def parse_timestamp(value):
    if not value:
        return None

    return datetime.fromisoformat(value)


def validate_columns(fieldnames):
    missing = REQUIRED_COLUMNS - set(fieldnames or [])

    if missing:
        raise ValueError(
            f"Missing required CSV columns: {sorted(missing)}"
        )


def transform_row(row):
    if not row["order_id"] or not row["customer_id"]:
        raise ValueError("Order ID or customer ID is missing")

    if not row["order_status"]:
        raise ValueError("Order status is missing")

    return {
        "order_id": row["order_id"],
        "customer_id": row["customer_id"],
        "order_status": row["order_status"],
        "order_purchase_timestamp": parse_timestamp(
            row["order_purchase_timestamp"]
        ),
        "order_approved_at": parse_timestamp(
            row["order_approved_at"]
        ),
        "order_delivered_carrier_date": parse_timestamp(
            row["order_delivered_carrier_date"]
        ),
        "order_delivered_customer_date": parse_timestamp(
            row["order_delivered_customer_date"]
        ),
        "order_estimated_delivery_date": parse_timestamp(
            row["order_estimated_delivery_date"]
        ),
        "source_file": CSV_FILE.name,
    }


def load_orders():
    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"Dataset not found: {CSV_FILE}"
        )

    total_read = 0
    total_inserted = 0
    total_invalid = 0
    batch = []

    with engine.begin() as connection:

        connection.execute(text(CREATE_TABLE_SQL))

        with CSV_FILE.open(
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)
            validate_columns(reader.fieldnames)

            for row in reader:
                total_read += 1

                try:
                    batch.append(transform_row(row))
                except (ValueError, TypeError) as error:
                    total_invalid += 1
                    print(
                        f"Invalid row {total_read}: {error}"
                    )
                    continue

                if len(batch) >= BATCH_SIZE:
                    result = connection.execute(
                        INSERT_SQL, batch
                    )

                    total_inserted += result.rowcount
                    batch.clear()

            if batch:
                result = connection.execute(
                    INSERT_SQL, batch
                )
                total_inserted += result.rowcount

    print("\n===== INGESTION SUMMARY =====")
    print(f"Total rows read: {total_read}")
    print(f"New rows inserted: {total_inserted}")
    print(f"Invalid rows: {total_invalid}")
    print(
        f"Already present or duplicate IDs: "
        f"{total_read - total_inserted - total_invalid}"
    )
    print("Pipeline completed successfully!")


if __name__ == "__main__":
    load_orders()
