
import json
from datetime import datetime

from sqlalchemy import text

from ingestion.config import engine, audit_engine


PIPELINE_NAME = "ecommerce_quality"

QUALITY_RULES = [

    {
        "name": "missing_order_id",
        "table": "orders",
        "count_sql": """
            SELECT COUNT(*)
            FROM orders
            WHERE order_id IS NULL
               OR TRIM(order_id) = ''
        """,
        "details_sql": """
            SELECT
                COALESCE(NULLIF(order_id, ''), row_hash)
                    AS record_key,
                'Order ID is missing' AS reason,
                JSON_OBJECT(
                    'order_id', order_id,
                    'customer_id', customer_id,
                    'order_status', order_status
                ) AS payload
            FROM orders
            WHERE order_id IS NULL
               OR TRIM(order_id) = ''
        """
    },

    {
        "name": "missing_customer_id",
        "table": "orders",
        "count_sql": """
            SELECT COUNT(*)
            FROM orders
            WHERE customer_id IS NULL
               OR TRIM(customer_id) = ''
        """,
        "details_sql": """
            SELECT
                row_hash AS record_key,
                'Customer ID is missing' AS reason,
                JSON_OBJECT(
                    'order_id', order_id,
                    'customer_id', customer_id
                ) AS payload
            FROM orders
            WHERE customer_id IS NULL
               OR TRIM(customer_id) = ''
        """
    },

    {
        "name": "invalid_purchase_timestamp",
        "table": "orders",
        "count_sql": """
            SELECT COUNT(*)
            FROM orders
            WHERE order_purchase_timestamp IS NULL
               OR TRIM(order_purchase_timestamp) = ''
               OR STR_TO_DATE(
                    order_purchase_timestamp,
                    '%Y-%m-%d %H:%i:%s'
               ) IS NULL
        """,
        "details_sql": """
            SELECT
                row_hash AS record_key,
                'Invalid purchase timestamp' AS reason,
                JSON_OBJECT(
                    'order_id', order_id,
                    'purchase_timestamp',
                    order_purchase_timestamp
                ) AS payload
            FROM orders
            WHERE order_purchase_timestamp IS NULL
               OR TRIM(order_purchase_timestamp) = ''
               OR STR_TO_DATE(
                    order_purchase_timestamp,
                    '%Y-%m-%d %H:%i:%s'
               ) IS NULL
        """
    },

    {
        "name": "duplicate_order_id",
        "table": "orders",
        "count_sql": """
            SELECT COUNT(*)
            FROM orders o
            INNER JOIN (
                SELECT order_id
                FROM orders
                WHERE order_id IS NOT NULL
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) d
            ON o.order_id = d.order_id
        """,
        "details_sql": """
            SELECT
                o.row_hash AS record_key,
                'Duplicate order ID' AS reason,
                JSON_OBJECT(
                    'order_id', o.order_id,
                    'customer_id', o.customer_id
                ) AS payload
            FROM orders o
            INNER JOIN (
                SELECT order_id
                FROM orders
                WHERE order_id IS NOT NULL
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) d
            ON o.order_id = d.order_id
        """
    },

    {
        "name": "orphan_customer_reference",
        "table": "orders",
        "count_sql": """
            SELECT COUNT(*)
            FROM orders o
            LEFT JOIN customers c
                ON o.customer_id = c.customer_id
            WHERE o.customer_id IS NOT NULL
              AND TRIM(o.customer_id) <> ''
              AND c.customer_id IS NULL
        """,
        "details_sql": """
            SELECT
                o.row_hash AS record_key,
                'Customer does not exist' AS reason,
                JSON_OBJECT(
                    'order_id', o.order_id,
                    'customer_id', o.customer_id
                ) AS payload
            FROM orders o
            LEFT JOIN customers c
                ON o.customer_id = c.customer_id
            WHERE o.customer_id IS NOT NULL
              AND TRIM(o.customer_id) <> ''
              AND c.customer_id IS NULL
        """
    },

    {
        "name": "orphan_order_item_reference",
        "table": "order_items",
        "count_sql": """
            SELECT COUNT(*)
            FROM order_items i
            LEFT JOIN orders o
                ON i.order_id = o.order_id
            WHERE o.order_id IS NULL
        """,
        "details_sql": """
            SELECT
                i.row_hash AS record_key,
                'Order item references missing order' AS reason,
                JSON_OBJECT(
                    'order_id', i.order_id,
                    'product_id', i.product_id,
                    'seller_id', i.seller_id
                ) AS payload
            FROM order_items i
            LEFT JOIN orders o
                ON i.order_id = o.order_id
            WHERE o.order_id IS NULL
        """
    },

    {
        "name": "negative_payment_value",
        "table": "order_payments",
        "count_sql": """
            SELECT COUNT(*)
            FROM order_payments
            WHERE payment_value REGEXP '^-?[0-9]+(\\\\.[0-9]+)?$'
              AND CAST(payment_value AS DECIMAL(12,2)) < 0
        """,
        "details_sql": """
            SELECT
                row_hash AS record_key,
                'Negative payment value' AS reason,
                JSON_OBJECT(
                    'order_id', order_id,
                    'payment_value', payment_value
                ) AS payload
            FROM order_payments
            WHERE payment_value REGEXP '^-?[0-9]+(\\\\.[0-9]+)?$'
              AND CAST(payment_value AS DECIMAL(12,2)) < 0
        """
    },
    {
    "name": "orphan_product_reference",
    "table": "order_items",
    "count_sql": """
        SELECT COUNT(*)
        FROM order_items i
        LEFT JOIN products p
            ON i.product_id = p.product_id
        WHERE p.product_id IS NULL
    """,
    "details_sql": """
        SELECT
            i.row_hash AS record_key,
            'Product does not exist' AS reason,
            JSON_OBJECT(
                'order_id', i.order_id,
                'product_id', i.product_id
            ) AS payload
        FROM order_items i
        LEFT JOIN products p
            ON i.product_id = p.product_id
        WHERE p.product_id IS NULL
    """
},
    {
    "name": "orphan_seller_reference",
    "table": "order_items",
    "count_sql": """
        SELECT COUNT(*)
        FROM order_items i
        LEFT JOIN sellers s
            ON i.seller_id = s.seller_id
        WHERE s.seller_id IS NULL
    """,
    "details_sql": """
        SELECT
            i.row_hash AS record_key,
            'Seller does not exist' AS reason,
            JSON_OBJECT(
                'order_id', i.order_id,
                'seller_id', i.seller_id
            ) AS payload
        FROM order_items i
        LEFT JOIN sellers s
            ON i.seller_id = s.seller_id
        WHERE s.seller_id IS NULL
    """
},
    {
    "name": "orphan_payment_reference",
    "table": "order_payments",
    "count_sql": """
        SELECT COUNT(*)
        FROM order_payments p
        LEFT JOIN orders o
            ON p.order_id = o.order_id
        WHERE o.order_id IS NULL
    """,
    "details_sql": """
        SELECT
            p.row_hash AS record_key,
            'Payment references missing order' AS reason,
            JSON_OBJECT(
                'order_id', p.order_id,
                'payment_type', p.payment_type
            ) AS payload
        FROM order_payments p
        LEFT JOIN orders o
            ON p.order_id = o.order_id
        WHERE o.order_id IS NULL
    """
},
    
]


def create_pipeline_run():

    with audit_engine.begin() as connection:

        result = connection.execute(
            text("""
                INSERT INTO pipeline_runs (
                    pipeline_name,
                    status
                )
                VALUES (
                    :pipeline_name,
                    'RUNNING'
                )
            """),
            {"pipeline_name": PIPELINE_NAME}
        )

        return result.lastrowid


def save_rejected_records(
    run_id,
    rule,
    connection
):

    query = text(rule["details_sql"])

    result = connection.execution_options(
        stream_results=True
    ).execute(query)

    insert_query = text("""
        INSERT INTO rejected_records (
            run_id,
            rule_name,
            source_table,
            record_key,
            reason,
            record_payload
        )
        VALUES (
            :run_id,
            :rule_name,
            :source_table,
            :record_key,
            :reason,
            :record_payload
        )
    """)

    total_saved = 0

    while True:

        rows = result.mappings().fetchmany(1000)

        if not rows:
            break

        records = []

        for row in rows:

            payload = row["payload"]

            if isinstance(payload, (dict, list)):
                payload = json.dumps(payload)

            records.append({
                "run_id": run_id,
                "rule_name": rule["name"],
                "source_table": rule["table"],
                "record_key": str(row["record_key"]),
                "reason": row["reason"],
                "record_payload": payload
            })

        with audit_engine.begin() as audit_connection:

            audit_connection.execute(
                insert_query,
                records
            )

        total_saved += len(records)

    result.close()

    return total_saved


def execute_quality_rule(run_id, rule):

    with engine.connect() as connection:

        failed_count = connection.execute(
            text(rule["count_sql"])
        ).scalar_one()

        saved_count = save_rejected_records(
            run_id,
            rule,
            connection
        )

    status = (
        "FAILED" if failed_count > 0 else "PASSED"
    )

    if saved_count != failed_count:
        raise RuntimeError(
            f"Count mismatch in {rule['name']}: "
            f"count={failed_count}, saved={saved_count}"
        )

    with audit_engine.begin() as connection:

        connection.execute(
            text("""
                INSERT INTO quality_results (
                    run_id,
                    rule_name,
                    source_table,
                    severity,
                    failed_records,
                    status
                )
                VALUES (
                    :run_id,
                    :rule_name,
                    :source_table,
                    'ERROR',
                    :failed_records,
                    :status
                )
            """),
            {
                "run_id": run_id,
                "rule_name": rule["name"],
                "source_table": rule["table"],
                "failed_records": failed_count,
                "status": status
            }
        )

    print(
        f"{rule['name']}: "
        f"{status} | "
        f"Failed records: {failed_count}"
    )

    return failed_count


def main():

    run_id = create_pipeline_run()

    total_failed_records = 0
    failed_rules = 0

    try:

        print(
            f"\nStarting quality pipeline. Run ID: {run_id}"
        )

        for rule in QUALITY_RULES:

            failed_count = execute_quality_rule(
                run_id,
                rule
            )

            total_failed_records += failed_count

            if failed_count > 0:
                failed_rules += 1

        final_status = (
            "FAILED" if failed_rules > 0 else "PASSED"
        )

        with audit_engine.begin() as connection:

            connection.execute(
                text("""
                    UPDATE pipeline_runs
                    SET
                        finished_at = NOW(),
                        status = :status,
                        total_rules = :total_rules,
                        failed_rules = :failed_rules,
                        total_failed_records = :total_failed
                    WHERE run_id = :run_id
                """),
                {
                    "run_id": run_id,
                    "status": final_status,
                    "total_rules": len(QUALITY_RULES),
                    "failed_rules": failed_rules,
                    "total_failed": total_failed_records
                }
            )

        print("\n========== QUALITY SUMMARY ==========")
        print(f"Run ID: {run_id}")
        print(f"Total rules: {len(QUALITY_RULES)}")
        print(f"Failed rules: {failed_rules}")
        print(f"Failed records: {total_failed_records}")
        print(f"Final status: {final_status}")

    except Exception as error:

        with audit_engine.begin() as connection:

            connection.execute(
                text("""
                    UPDATE pipeline_runs
                    SET
                        finished_at = NOW(),
                        status = 'ERROR',
                        error_message = :error
                    WHERE run_id = :run_id
                """),
                {
                    "run_id": run_id,
                    "error": str(error)[:60000]
                }
            )

        raise


if __name__ == "__main__":
    main()
