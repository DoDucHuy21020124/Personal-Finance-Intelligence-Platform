"""
Generate Gold dimension and fact tables from Delta `stg_*` datasets on MinIO
and persist them into PostgreSQL.

Usage:
  python generate_dim_fact_postgres.py --minio-endpoint http://localhost:9094 \
      --minio-access-key minioadmin --minio-secret-key minioadmin \
      --bucket pfip --pg-host localhost --pg-port 5432 --pg-db financial_db

This script uses Spark to read Delta tables from `s3a://{bucket}/silver/<table>`
and converts them to pandas for transformations before writing to Postgres.
"""

from __future__ import annotations

import psycopg2
from datetime import timedelta

import pandas as pd
from pyspark.sql import SparkSession


GOLD_SCHEMA = "gold_finance"


CREATE_DDL = """
    CREATE SCHEMA IF NOT EXISTS gold_finance;
    SET search_path TO gold_finance;

    CREATE TABLE IF NOT EXISTS dim_users (
        user_key       SERIAL PRIMARY KEY,
        user_id        TEXT NOT NULL UNIQUE,
        name           TEXT NOT NULL,
        city           TEXT NOT NULL,
        birthday       TEXT NOT NULL,
        gender         TEXT NOT NULL,
        email          TEXT NOT NULL,
        income_range   TEXT NOT NULL,
        valid_from_ts  TEXT NOT NULL,
        valid_to_ts    TEXT,
        is_current     INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS dim_linked_accounts (
        account_key    SERIAL PRIMARY KEY,
        account_id     TEXT NOT NULL UNIQUE,
        user_id        TEXT NOT NULL,
        account_type   TEXT NOT NULL,
        provider       TEXT NOT NULL,
        currency       TEXT NOT NULL,
        valid_from_ts  TEXT NOT NULL,
        valid_to_ts    TEXT,
        is_current     INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS dim_merchant (
        merchant_key   SERIAL PRIMARY KEY,
        merchant_id    TEXT NOT NULL UNIQUE,
        merchant_name  TEXT NOT NULL,
        categories     TEXT NOT NULL,
        is_online      INTEGER NOT NULL,
        valid_from_ts  TEXT NOT NULL,
        valid_to_ts    TEXT,
        is_current     INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS dim_category (
        category_key   SERIAL PRIMARY KEY,
        category_id    TEXT NOT NULL UNIQUE,
        category_name  TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS dim_date (
        date_key        INTEGER PRIMARY KEY,
        calendar_date   TEXT NOT NULL UNIQUE,
        day_of_week     TEXT NOT NULL,
        month           INTEGER NOT NULL,
        year            INTEGER NOT NULL,
        is_weekend      INTEGER NOT NULL,
        is_month_start  INTEGER NOT NULL,
        is_month_end    INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS dim_payment_method (
        payment_key     SERIAL PRIMARY KEY,
        payment_method  TEXT NOT NULL UNIQUE
    );

    CREATE TABLE IF NOT EXISTS fact_transaction (
        transaction_id       TEXT PRIMARY KEY,
        user_key             INTEGER NOT NULL REFERENCES dim_users(user_key),
        account_key          INTEGER NOT NULL REFERENCES dim_linked_accounts(account_key),
        merchant_key         INTEGER REFERENCES dim_merchant(merchant_key),
        category_key         INTEGER NOT NULL REFERENCES dim_category(category_key),
        transaction_date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
        payment_method_key   INTEGER NOT NULL REFERENCES dim_payment_method(payment_key),
        amount               REAL NOT NULL,
        is_recurring         INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS fact_budget (
        budget_id               TEXT PRIMARY KEY,
        user_key                INTEGER NOT NULL REFERENCES dim_users(user_key),
        category_key            INTEGER NOT NULL REFERENCES dim_category(category_key),
        budget_month_date_key   INTEGER NOT NULL REFERENCES dim_date(date_key),
        budget_month            TEXT NOT NULL,
        limit_month             REAL NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_fact_transaction_user_date
        ON fact_transaction (user_key, transaction_date_key);

    CREATE INDEX IF NOT EXISTS idx_fact_transaction_account_date
        ON fact_transaction (account_key, transaction_date_key);

    CREATE INDEX IF NOT EXISTS idx_fact_budget_user_month
        ON fact_budget (user_key, budget_month_date_key);
"""

# Inline configuration (replace with your environment settings if needed)
MINIO_ENDPOINT = "http://localhost:9094"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET = "pfip"

SILVER_OFFLINE_DIR = f"s3a://{BUCKET}/silver/offline"

PG_HOST = "localhost"
PG_PORT = 5432
PG_DB = "financial_db"
PG_USER = "postgres"
PG_PASSWORD = "postgres"


# No argparse: configuration above is used directly


def build_spark(minio_endpoint: str, access_key: str, secret_key: str):
    builder = (
        SparkSession.builder.appName("dim-fact-generator")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint.replace("http://", "").replace("https://", ""))
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return builder.getOrCreate()


def ensure_str_date(series: pd.Series):
    return pd.to_datetime(series).dt.strftime("%Y-%m-%d")


def ensure_str_ts(series: pd.Series):
    return pd.to_datetime(series).dt.strftime("%Y-%m-%d %H:%M:%S")


WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def build_dim_users(stg_users: pd.DataFrame):
    dim_users = (
        stg_users.sort_values(["raw_id", "user_id"], kind="mergesort")
        .drop_duplicates(subset=["user_id"], keep="first")
        .reset_index(drop=True)
    )
    dim_users = dim_users.rename(columns={"full_name": "name"})
    dim_users["birthday"] = ensure_str_date(dim_users["birthday"])
    dim_users["valid_from_ts"] = ensure_str_ts(dim_users["created_ts"])
    dim_users["valid_to_ts"] = None
    dim_users["is_current"] = 1
    return dim_users[
        [
            "user_id",
            "name",
            "city",
            "birthday",
            "gender",
            "email",
            "income_range",
            "valid_from_ts",
            "valid_to_ts",
            "is_current",
        ]
    ]


def build_dim_linked_accounts(stg_accounts: pd.DataFrame):
    dim_accounts = (
        stg_accounts.sort_values(["raw_id", "account_id"], kind="mergesort")
        .drop_duplicates(subset=["account_id"], keep="first")
        .reset_index(drop=True)
    )
    dim_accounts["valid_from_ts"] = ensure_str_ts(dim_accounts["created_ts"])
    dim_accounts["valid_to_ts"] = None
    dim_accounts["is_current"] = 1
    return dim_accounts[
        [
            "account_id",
            "user_id",
            "account_type",
            "provider",
            "currency",
            "valid_from_ts",
            "valid_to_ts",
            "is_current",
        ]
    ]


def build_dim_merchant(stg_merchants: pd.DataFrame):
    dim_merchants = (
        stg_merchants.sort_values(["raw_id", "merchant_id"], kind="mergesort")
        .drop_duplicates(subset=["merchant_id"], keep="first")
        .reset_index(drop=True)
    )
    dim_merchants = dim_merchants.rename(columns={"category_name": "categories"})
    dim_merchants["is_online"] = dim_merchants["is_online"].fillna(False).astype(int)
    dim_merchants["valid_from_ts"] = ensure_str_ts(dim_merchants["created_ts"])
    dim_merchants["valid_to_ts"] = None
    dim_merchants["is_current"] = 1
    return dim_merchants[
        [
            "merchant_id",
            "merchant_name",
            "categories",
            "is_online",
            "valid_from_ts",
            "valid_to_ts",
            "is_current",
        ]
    ]


def build_dim_category(stg_categories: pd.DataFrame):
    dim_categories = (
        stg_categories.sort_values(["raw_id", "category_id"], kind="mergesort")
        .drop_duplicates(subset=["category_id"], keep="first")
        .reset_index(drop=True)
    )
    return dim_categories[["category_id", "category_name"]]


def build_dim_date(stg_transactions: pd.DataFrame, stg_budgets: pd.DataFrame):
    transaction_dates = pd.to_datetime(stg_transactions["transaction_date"]).dt.date
    budget_dates = pd.to_datetime(stg_budgets["budget_month"]).dt.date

    start_date = min(transaction_dates.min(), budget_dates.min())
    end_date = max(transaction_dates.max(), budget_dates.max())

    rows = []
    current = start_date
    while current <= end_date:
        next_day = current + timedelta(days=1)
        rows.append(
            {
                "date_key": int(current.strftime("%Y%m%d")),
                "calendar_date": current.isoformat(),
                "day_of_week": WEEKDAYS[current.weekday()],
                "month": current.month,
                "year": current.year,
                "is_weekend": 1 if current.weekday() >= 5 else 0,
                "is_month_start": 1 if current.day == 1 else 0,
                "is_month_end": 1 if next_day.month != current.month else 0,
            }
        )
        current = next_day

    return pd.DataFrame(rows)


def build_dim_payment_method(stg_transactions: pd.DataFrame):
    payment_methods = (
        stg_transactions[["payment_method"]]
        .drop_duplicates()
        .sort_values("payment_method", kind="mergesort")
        .reset_index(drop=True)
    )
    return payment_methods


def build_fact_transaction(
    stg_transactions: pd.DataFrame,
    dim_users: pd.DataFrame,
    dim_accounts: pd.DataFrame,
    dim_merchants: pd.DataFrame,
    dim_categories: pd.DataFrame,
    dim_payment_methods: pd.DataFrame,
):
    user_map = dim_users.set_index("user_id")["user_key"]
    account_map = dim_accounts.set_index("account_id")["account_key"]
    merchant_map = dim_merchants.set_index("merchant_id")["merchant_key"]
    category_map = dim_categories.set_index("category_id")["category_key"]
    payment_map = dim_payment_methods.set_index("payment_method")["payment_key"]

    facts = stg_transactions.copy()
    facts["user_key"] = facts["user_id"].map(user_map)
    facts["account_key"] = facts["account_id"].map(account_map)
    facts["merchant_key"] = facts["merchant_id"].map(merchant_map)
    facts["category_key"] = facts["category_id"].map(category_map)
    facts["transaction_date_key"] = pd.to_datetime(facts["transaction_date"]).dt.strftime("%Y%m%d").astype(int)
    facts["payment_method_key"] = facts["payment_method"].map(payment_map)
    facts["is_recurring"] = facts["is_recurring"].fillna(False).astype(int)

    facts = facts.dropna(
        subset=["user_key", "account_key", "category_key", "transaction_date_key", "payment_method_key"]
    ).copy()

    facts["user_key"] = facts["user_key"].astype(int)
    facts["account_key"] = facts["account_key"].astype(int)
    facts["category_key"] = facts["category_key"].astype(int)
    facts["payment_method_key"] = facts["payment_method_key"].astype(int)
    facts["merchant_key"] = facts["merchant_key"].where(pd.notnull(facts["merchant_key"]), None)

    return facts[
        [
            "transaction_id",
            "user_key",
            "account_key",
            "merchant_key",
            "category_key",
            "transaction_date_key",
            "payment_method_key",
            "amount",
            "is_recurring",
        ]
    ]


def build_fact_budget(stg_budgets: pd.DataFrame, dim_users: pd.DataFrame, dim_categories: pd.DataFrame):
    user_map = dim_users.set_index("user_id")["user_key"]
    category_map = dim_categories.set_index("category_id")["category_key"]

    facts = stg_budgets.copy()
    facts["user_key"] = facts["user_id"].map(user_map)
    facts["category_key"] = facts["category_id"].map(category_map)
    facts["budget_month_date_key"] = pd.to_datetime(facts["budget_month"]).dt.strftime("%Y%m%d").astype(int)
    facts["budget_month"] = ensure_str_date(facts["budget_month"]) 

    facts = facts.dropna(subset=["user_key", "category_key"]).copy()
    facts["user_key"] = facts["user_key"].astype(int)
    facts["category_key"] = facts["category_key"].astype(int)

    return facts[
        [
            "budget_id",
            "user_key",
            "category_key",
            "budget_month_date_key",
            "budget_month",
            "limit_amount",
        ]
    ].rename(columns={"limit_amount": "limit_month"})


def qualified_table(table_name: str):
    return f"{GOLD_SCHEMA}.{table_name}"


def validate_dataframe(
    table_name: str,
    df: pd.DataFrame,
    key_cols: list[str],
    required_cols: list[str],
):
    missing_cols = [col for col in key_cols + required_cols if col not in df.columns]
    if missing_cols:
        raise ValueError(f"{table_name} missing required columns: {', '.join(missing_cols)}")

    null_counts = df[required_cols].isna().sum()
    null_cols = [f"{col}={count}" for col, count in null_counts.items() if count > 0]
    if null_cols:
        raise ValueError(f"{table_name} has null required values: {', '.join(null_cols)}")

    duplicate_count = int(df.duplicated(subset=key_cols).sum())
    if duplicate_count:
        raise ValueError(f"{table_name} has {duplicate_count:,} duplicate rows by {', '.join(key_cols)}")


def upsert_table(
    conn: psycopg2.extensions.connection,
    table_name: str,
    df: pd.DataFrame,
    conflict_cols: list[str],
):
    if df.empty:
        return 0
    cols = list(df.columns)
    placeholders = ",".join(["%s" for _ in cols])
    col_names = ",".join(cols)
    conflict_names = ",".join(conflict_cols)
    update_cols = [col for col in cols if col not in conflict_cols]
    if update_cols:
        update_clause = "DO UPDATE SET " + ", ".join([f"{col} = EXCLUDED.{col}" for col in update_cols])
    else:
        update_clause = "DO NOTHING"
    rows = []
    for row in df[cols].itertuples(index=False, name=None):
        cleaned = tuple(None if pd.isna(x) else x for x in row)
        rows.append(cleaned)
    sql = (
        f"INSERT INTO {qualified_table(table_name)} ({col_names}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_names}) {update_clause}"
    )
    cur = conn.cursor()
    cur.executemany(sql, rows)
    affected_rows = cur.rowcount
    cur.close()
    return affected_rows


def read_table(conn: psycopg2.extensions.connection, table_name: str, columns: list[str]):
    col_names = ",".join(columns)
    return pd.read_sql_query(f"SELECT {col_names} FROM {qualified_table(table_name)}", conn)


def main():
    spark = build_spark(MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY)
    spark.sparkContext.setLogLevel("WARN")

    stg_users = spark.read.format("delta").load(f"{SILVER_OFFLINE_DIR}/stg_users").toPandas()
    stg_accounts = spark.read.format("delta").load(f"{SILVER_OFFLINE_DIR}/stg_linked_accounts").toPandas()
    stg_categories = spark.read.format("delta").load(f"{SILVER_OFFLINE_DIR}/stg_categories").toPandas()
    stg_merchants = spark.read.format("delta").load(f"{SILVER_OFFLINE_DIR}/stg_merchants").toPandas()
    stg_transactions = spark.read.format("delta").load(f"{SILVER_OFFLINE_DIR}/stg_transactions").toPandas()
    stg_budgets = spark.read.format("delta").load(f"{SILVER_OFFLINE_DIR}/stg_budgets").toPandas()

    dim_users = build_dim_users(stg_users)
    dim_accounts = build_dim_linked_accounts(stg_accounts)
    dim_merchants = build_dim_merchant(stg_merchants)
    dim_categories = build_dim_category(stg_categories)
    dim_dates = build_dim_date(stg_transactions, stg_budgets)
    dim_payment_methods = build_dim_payment_method(stg_transactions)

    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD)
    try:
        cur = conn.cursor()
        cur.execute(CREATE_DDL)
        conn.commit()

        validate_dataframe("dim_users", dim_users, ["user_id"], [col for col in dim_users.columns if col != "valid_to_ts"])
        validate_dataframe(
            "dim_linked_accounts",
            dim_accounts,
            ["account_id"],
            [col for col in dim_accounts.columns if col != "valid_to_ts"],
        )
        validate_dataframe(
            "dim_merchant",
            dim_merchants,
            ["merchant_id"],
            [col for col in dim_merchants.columns if col != "valid_to_ts"],
        )
        validate_dataframe("dim_category", dim_categories, ["category_id"], list(dim_categories.columns))
        validate_dataframe("dim_date", dim_dates, ["date_key"], list(dim_dates.columns))
        validate_dataframe("dim_payment_method", dim_payment_methods, ["payment_method"], list(dim_payment_methods.columns))

        print("Upserting dim_users...")
        print(f"  {upsert_table(conn, 'dim_users', dim_users, ['user_id']):,} rows affected")
        print("Upserting dim_linked_accounts...")
        print(f"  {upsert_table(conn, 'dim_linked_accounts', dim_accounts, ['account_id']):,} rows affected")
        print("Upserting dim_merchant...")
        print(f"  {upsert_table(conn, 'dim_merchant', dim_merchants, ['merchant_id']):,} rows affected")
        print("Upserting dim_category...")
        print(f"  {upsert_table(conn, 'dim_category', dim_categories, ['category_id']):,} rows affected")
        print("Upserting dim_date...")
        print(f"  {upsert_table(conn, 'dim_date', dim_dates, ['date_key']):,} rows affected")
        print("Upserting dim_payment_method...")
        print(f"  {upsert_table(conn, 'dim_payment_method', dim_payment_methods, ['payment_method']):,} rows affected")

        dim_users = read_table(conn, "dim_users", ["user_key", "user_id"])
        dim_accounts = read_table(conn, "dim_linked_accounts", ["account_key", "account_id"])
        dim_merchants = read_table(conn, "dim_merchant", ["merchant_key", "merchant_id"])
        dim_categories = read_table(conn, "dim_category", ["category_key", "category_id"])
        dim_payment_methods = read_table(conn, "dim_payment_method", ["payment_key", "payment_method"])

        fact_transactions = build_fact_transaction(
            stg_transactions, dim_users, dim_accounts, dim_merchants, dim_categories, dim_payment_methods
        )
        fact_budgets = build_fact_budget(stg_budgets, dim_users, dim_categories)

        validate_dataframe("fact_transaction", fact_transactions, ["transaction_id"], [
            "transaction_id",
            "user_key",
            "account_key",
            "category_key",
            "transaction_date_key",
            "payment_method_key",
            "amount",
            "is_recurring",
        ])
        validate_dataframe("fact_budget", fact_budgets, ["budget_id"], list(fact_budgets.columns))

        print("Upserting fact_transaction...")
        print(f"  {upsert_table(conn, 'fact_transaction', fact_transactions, ['transaction_id']):,} rows affected")
        print("Upserting fact_budget...")
        print(f"  {upsert_table(conn, 'fact_budget', fact_budgets, ['budget_id']):,} rows affected")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    main()
