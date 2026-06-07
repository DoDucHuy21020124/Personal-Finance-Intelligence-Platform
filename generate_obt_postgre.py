from __future__ import annotations

import psycopg2


PG_HOST = "localhost"
PG_PORT = 5432
PG_DB = "financial_db"
PG_USER = "postgres"
PG_PASSWORD = "postgres"
GOLD_SCHEMA = "gold_finance"


CREATE_DDL = """
    CREATE SCHEMA IF NOT EXISTS gold_finance;
    SET search_path TO gold_finance;

    CREATE TABLE IF NOT EXISTS obt_user_transaction (
        transaction_id        TEXT PRIMARY KEY,
        transaction_date      TEXT NOT NULL,
        month                 INTEGER NOT NULL,
        year                  INTEGER NOT NULL,
        day_of_week           TEXT NOT NULL,
        user_id               TEXT NOT NULL,
        user_name             TEXT NOT NULL,
        city                  TEXT NOT NULL,
        gender                TEXT NOT NULL,
        income_range          TEXT NOT NULL,
        account_id            TEXT NOT NULL,
        account_type          TEXT NOT NULL,
        currency              TEXT NOT NULL,
        merchant_id           TEXT,
        merchant_name         TEXT,
        merchant_categories   TEXT,
        amount                REAL NOT NULL,
        is_recurring          INTEGER NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_obt_user_transaction_date
        ON obt_user_transaction (transaction_date);

    CREATE INDEX IF NOT EXISTS idx_obt_user_transaction_user_date
        ON obt_user_transaction (user_id, transaction_date);
"""


REQUIRED_TABLES = [
    "fact_transaction",
    "dim_date",
    "dim_users",
    "dim_linked_accounts",
    "dim_merchant",
]


UPSERT_OBT_SQL = """
    INSERT INTO obt_user_transaction (
        transaction_id,
        transaction_date,
        month,
        year,
        day_of_week,
        user_id,
        user_name,
        city,
        gender,
        income_range,
        account_id,
        account_type,
        currency,
        merchant_id,
        merchant_name,
        merchant_categories,
        amount,
        is_recurring
    )
    SELECT
        ft.transaction_id,
        d.calendar_date AS transaction_date,
        d.month,
        d.year,
        d.day_of_week,
        u.user_id,
        u.name AS user_name,
        u.city,
        u.gender,
        u.income_range,
        a.account_id,
        a.account_type,
        a.currency,
        m.merchant_id,
        m.merchant_name,
        m.categories AS merchant_categories,
        ft.amount,
        ft.is_recurring
    FROM fact_transaction ft
    JOIN dim_date d
        ON d.date_key = ft.transaction_date_key
    JOIN dim_users u
        ON u.user_key = ft.user_key
    JOIN dim_linked_accounts a
        ON a.account_key = ft.account_key
    LEFT JOIN dim_merchant m
        ON m.merchant_key = ft.merchant_key
    ON CONFLICT (transaction_id) DO UPDATE SET
        transaction_date = EXCLUDED.transaction_date,
        month = EXCLUDED.month,
        year = EXCLUDED.year,
        day_of_week = EXCLUDED.day_of_week,
        user_id = EXCLUDED.user_id,
        user_name = EXCLUDED.user_name,
        city = EXCLUDED.city,
        gender = EXCLUDED.gender,
        income_range = EXCLUDED.income_range,
        account_id = EXCLUDED.account_id,
        account_type = EXCLUDED.account_type,
        currency = EXCLUDED.currency,
        merchant_id = EXCLUDED.merchant_id,
        merchant_name = EXCLUDED.merchant_name,
        merchant_categories = EXCLUDED.merchant_categories,
        amount = EXCLUDED.amount,
        is_recurring = EXCLUDED.is_recurring;
"""


def connect():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def missing_required_tables(conn: psycopg2.extensions.connection):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = %s
              AND table_name = ANY(%s)
            """,
            (GOLD_SCHEMA, REQUIRED_TABLES),
        )
        existing = {row[0] for row in cur.fetchall()}

    return [table_name for table_name in REQUIRED_TABLES if table_name not in existing]


def build_obt(conn: psycopg2.extensions.connection):
    with conn.cursor() as cur:
        cur.execute(UPSERT_OBT_SQL)
        merged_rows = cur.rowcount

    return merged_rows


def count_obt_rows(conn: psycopg2.extensions.connection):
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM gold_finance.obt_user_transaction")
        return cur.fetchone()[0]


def main():
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_DDL)
        conn.commit()

        missing = missing_required_tables(conn)
        if missing:
            print("Missing required PostgreSQL tables:", ", ".join(missing))
            print("Run generate_dim_fact_postgres.py before this OBT job.")
            return

        print("Upserting obt_user_transaction from PostgreSQL facts and dimensions...")
        merged_rows = build_obt(conn)
        total_rows = count_obt_rows(conn)
        conn.commit()

        print(f"  {merged_rows:,} rows merged")
        print(f"  {total_rows:,} total rows in obt_user_transaction")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
