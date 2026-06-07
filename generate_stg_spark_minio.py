from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
# from deltalake.writer import write_deltalake


BASE_DIR = Path(__file__).resolve().parent
BUCKET = "pfip"
MINIO_ENDPOINT = "localhost:9094"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

BRONZE_DIR = f"s3a://{BUCKET}/bronze"
SILVER_OFFLINE_DIR = f"s3a://{BUCKET}/silver/offline"

RAW_TABLE_PATHS = {
	"users": f"{BRONZE_DIR}/users",
	"accounts": f"{BRONZE_DIR}/linked_accounts",
	"categories": f"{BRONZE_DIR}/categories",
	"merchants": f"{BRONZE_DIR}/merchants",
	"transactions": f"{BRONZE_DIR}/transactions",
	"budgets": f"{BRONZE_DIR}/budgets",
}

EVENT_TIME_COLUMNS = {
	"users": "created_ts",
	"accounts": "created_ts",
	"categories": "created_ts",
	"merchants": "created_ts",
	"transactions": "transaction_ts",
	"budgets": "created_ts",
}


def build_spark():
	return (
		SparkSession.builder.appName("silver-transform-minio")
		.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.0")
		.config("spark.sql.session.timeZone", "UTC")
		.config("spark.sql.adaptive.enabled", "true")
		.config("spark.sql.adaptive.skewJoin.enabled", "true")
		.config("spark.sql.shuffle.partitions", "16")
		.config("spark.sql.legacy.parquet.nanosAsLong", "true")
		.config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
		.config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
		.config("spark.hadoop.fs.s3a.endpoint", f"http://{MINIO_ENDPOINT}")
		.config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
		.config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
		.config("spark.hadoop.fs.s3a.path.style.access", "true")
		.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
		.config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
		.getOrCreate()
	)


def read_table_data(path: str, spark: SparkSession):
	return spark.read.format("delta").load(path)


def normalize_timestamp_column(df: DataFrame, column_name: str):
	field = next((schema_field for schema_field in df.schema.fields if schema_field.name == column_name), None)
	if field is None:
		return F.lit(None).cast("timestamp")

	data_type = field.dataType.simpleString()
	if data_type in {"bigint", "long"}:
		return F.expr(f"timestamp_micros(CAST({column_name} / 1000 AS BIGINT))")

	return F.to_timestamp(F.col(column_name))


def normalize_whitespace(column_name: str):
	return F.trim(F.regexp_replace(F.col(column_name), r"\s+", " "))


def normalize_lower(column_name: str):
	return F.lower(normalize_whitespace(column_name))


def normalize_title(column_name: str):
	return F.initcap(normalize_lower(column_name))


def normalize_snake_text(column_name: str):
	return F.regexp_replace(normalize_lower(column_name), r"[^a-z0-9]+", "_")


def parse_amount_text(column_name: str):
	raw = normalize_whitespace(column_name)
	cleaned = F.regexp_replace(raw, r"[^0-9,().-]", "")
	cleaned = F.regexp_replace(cleaned, ",", "")
	numeric = F.regexp_extract(cleaned, r"([0-9]+(?:\.[0-9]+)?)", 1).cast("double")
	is_negative = (
		raw.rlike(r"^\s*-")
		| raw.rlike(r"^\s*\(")
		| raw.rlike(r"^\s*VND\s*-")
		| raw.rlike(r"^\s*-\s*VND")
	)
	return F.when(F.col(column_name).isNull(), F.lit(None).cast("double")).otherwise(
		F.when(is_negative, -numeric).otherwise(numeric)
	)


def dedup_keep_latest(df: DataFrame, key_cols: list[str], event_time_col: str):
	repartitioned = df.repartition(*[F.col(col) for col in key_cols])
	window = Window.partitionBy(*key_cols).orderBy(
		F.col(event_time_col).desc_nulls_last(),
		F.col("ingest_ts").desc_nulls_last(),
		F.col("source_offset").desc_nulls_last(),
		F.col("batch_id").desc_nulls_last(),
		F.col("raw_id").desc_nulls_last(),
	)
	return (
		repartitioned.withColumn("_rn", F.row_number().over(window))
		.filter(F.col("_rn") == 1)
		.drop("_rn")
	)


def transform_users(raw_users: DataFrame):
	users = raw_users.select(
		"raw_id",
		"ingest_ts",
		"batch_id",
		"source_offset",
		"user_id",
		normalize_title("name").alias("full_name"),
		normalize_title("city").alias("city"),
		F.to_date("birthday").alias("birthday"),
		normalize_lower("gender").alias("gender"),
		normalize_lower("email").alias("email"),
		normalize_lower("income_range").alias("income_range"),
		normalize_timestamp_column(raw_users, "created_ts").alias("created_ts"),
	)
	return dedup_keep_latest(users, ["user_id"], EVENT_TIME_COLUMNS["users"])


def transform_accounts(raw_accounts: DataFrame):
	accounts = raw_accounts.select(
		"raw_id",
		"ingest_ts",
		"batch_id",
		"source_offset",
		"account_id",
		"user_id",
		normalize_lower("account_type").alias("account_type"),
		normalize_whitespace("provider").alias("provider"),
		F.upper(normalize_whitespace("currency")).alias("currency"),
		normalize_timestamp_column(raw_accounts, "created_ts").alias("created_ts"),
	)
	return dedup_keep_latest(accounts, ["account_id"], EVENT_TIME_COLUMNS["accounts"])


def transform_categories(raw_categories: DataFrame):
	categories = raw_categories.select(
		"raw_id",
		"ingest_ts",
		"batch_id",
		"source_offset",
		"category_id",
		normalize_lower("category_name").alias("category_name"),
		normalize_timestamp_column(raw_categories, "created_ts").alias("created_ts"),
	)
	return dedup_keep_latest(categories, ["category_id"], EVENT_TIME_COLUMNS["categories"])


def transform_merchants(raw_merchants: DataFrame):
	merchants = raw_merchants.select(
		"raw_id",
		"ingest_ts",
		"batch_id",
		"source_offset",
		"merchant_id",
		normalize_whitespace("merchant_name").alias("merchant_name"),
		normalize_lower("categories").alias("category_name"),
		F.col("is_online").cast("boolean").alias("is_online"),
		normalize_timestamp_column(raw_merchants, "created_ts").alias("created_ts"),
	)
	return dedup_keep_latest(merchants, ["merchant_id"], EVENT_TIME_COLUMNS["merchants"])


def transform_transactions(raw_transactions: DataFrame):
	transactions = raw_transactions.select(
		"raw_id",
		"ingest_ts",
		"batch_id",
		"source_offset",
		"transaction_id",
		"user_id",
		"account_id",
		"merchant_id",
		normalize_timestamp_column(raw_transactions, "transaction_ts").alias("transaction_ts"),
		"category_id",
		parse_amount_text("amount").alias("amount"),
		F.coalesce(F.col("is_recurring").cast("boolean"), F.lit(False)).alias("is_recurring"),
		F.when(F.col("payment_method").isNull(), F.lit("unknown"))
		.otherwise(normalize_snake_text("payment_method"))
		.alias("payment_method"),
		F.col("transaction_date").cast("date").alias("transaction_date"),
	)
	return dedup_keep_latest(transactions, ["transaction_id"], EVENT_TIME_COLUMNS["transactions"])


def transform_budgets(raw_budgets: DataFrame):
	budgets = raw_budgets.select(
		"raw_id",
		"ingest_ts",
		"batch_id",
		"source_offset",
		"budget_id",
		"user_id",
		"category_id",
		F.col("budget_month").cast("date").alias("budget_month"),
		parse_amount_text("limit_amount").alias("limit_amount"),
		normalize_timestamp_column(raw_budgets, "created_ts").alias("created_ts"),
	)
	return dedup_keep_latest(budgets, ["budget_id"], EVENT_TIME_COLUMNS["budgets"])

# using deltalake to write Delta tables directly to MinIO with S3-compatible storage options
def write_stg(df: DataFrame, dataset_name: str):
	target = f"{SILVER_OFFLINE_DIR}/{dataset_name}"
	df.write.format("delta").mode("overwrite").save(target)


def main():
	spark = build_spark()
	spark.sparkContext.setLogLevel("WARN")

	raw_tables = {
		table_name: read_table_data(table_path, spark)
		for table_name, table_path in RAW_TABLE_PATHS.items()
	}

	write_stg(transform_users(raw_tables["users"]), "stg_users")
	write_stg(transform_accounts(raw_tables["accounts"]), "stg_linked_accounts")
	write_stg(transform_categories(raw_tables["categories"]), "stg_categories")
	write_stg(transform_merchants(raw_tables["merchants"]), "stg_merchants")
	write_stg(transform_transactions(raw_tables["transactions"]), "stg_transactions")
	write_stg(transform_budgets(raw_tables["budgets"]), "stg_budgets")

	spark.stop()


if __name__ == "__main__":
	main()
