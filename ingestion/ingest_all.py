
import csv
import hashlib
import json
import re

from pathlib import Path

from sqlalchemy import text

from ingestion.config import engine, PROJECT_ROOT
from ingestion.dataset_config import DATASETS


DATA_DIR = PROJECT_ROOT / "data" / "raw" / "olist"

BATCH_SIZE = 1000


def validate_identifier(name):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")

    return f"`{name}`"


def create_table(connection, table_name, columns):

    table = validate_identifier(table_name)

    column_definitions = []

    for column in columns:
        safe_column = validate_identifier(column)
        column_definitions.append(
            f"{safe_column} LONGTEXT"
        )

    column_definitions.extend([
        "`row_hash` CHAR(64) NOT NULL",
        "`source_file` VARCHAR(255) NOT NULL",
        "`loaded_at` TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
        "PRIMARY KEY (`row_hash`)"
    ])

    sql = f"""
    CREATE TABLE IF NOT EXISTS {table} (
        {", ".join(column_definitions)}
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """

    connection.execute(text(sql))


def create_insert_query(table_name, columns):

    table = validate_identifier(table_name)

    all_columns = columns + [
        "row_hash",
        "source_file"
    ]

    safe_columns = [
        validate_identifier(column)
        for column in all_columns
    ]

    placeholders = [
        f":{column}"
        for column in all_columns
    ]

    return text(f"""
        INSERT IGNORE INTO {table}
        ({", ".join(safe_columns)})
        VALUES ({", ".join(placeholders)})
    """)


def calculate_row_hash(row):

    serialized = json.dumps(
        row,
        sort_keys=True,
        ensure_ascii=False
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()


def ingest_dataset(dataset_name, config):

    file_path = DATA_DIR / config["file"]
    table_name = config["table"]

    if not file_path.exists():
        raise FileNotFoundError(
            f"Dataset not found: {file_path}"
        )

    total_read = 0
    total_inserted = 0
    batch = []

    print(f"\nStarting ingestion: {dataset_name}")

    with file_path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        columns = reader.fieldnames

        if not columns:
            raise ValueError("CSV contains no columns")

        if len(columns) != len(set(columns)):
            raise ValueError("CSV has duplicate column names")

        for column in columns:
            validate_identifier(column)

        with engine.begin() as connection:

            create_table(
                connection,
                table_name,
                columns
            )

            insert_query = create_insert_query(
                table_name,
                columns
            )

            for row in reader:

                total_read += 1

                row_hash = calculate_row_hash(row)

                record = dict(row)

                record["row_hash"] = row_hash
                record["source_file"] = file_path.name

                batch.append(record)

                if len(batch) >= BATCH_SIZE:

                    result = connection.execute(
                        insert_query,
                        batch
                    )

                    total_inserted += result.rowcount
                    batch.clear()

            if batch:

                result = connection.execute(
                    insert_query,
                    batch
                )

                total_inserted += result.rowcount

    print(f"Rows read: {total_read}")
    print(f"New records: {total_inserted}")
    print(f"Existing records: {total_read - total_inserted}")
    print(f"Completed: {dataset_name}")

    return {
        "dataset": dataset_name,
        "rows_read": total_read,
        "rows_inserted": total_inserted,
    }


def main():

    results = []

    for dataset_name, config in DATASETS.items():

        result = ingest_dataset(
            dataset_name,
            config
        )

        results.append(result)

    print("\n========== FINAL SUMMARY ==========")

    for result in results:
        print(
            f"{result['dataset']}: "
            f"{result['rows_inserted']} inserted / "
            f"{result['rows_read']} read"
        )

    print("\nAll datasets processed successfully!")


if __name__ == "__main__":
    main()
