from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, Project
from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import SparkSource
from feast.types import Float32, Int64, String


project = Project(
    name="pfip_feature_store",
    description="Feast repository for Personal Finance Intelligence Platform features",
)

user = Entity(name="user", join_keys=["user_id"])

BUCKET = "pfip"
SILVER_OFFLINE_DIR = f"s3a://{BUCKET}/silver/offline"
SILVER_ONLINE_DIR = f"s3a://{BUCKET}/silver/online"

STG_USERS_PATH = f"{SILVER_OFFLINE_DIR}/stg_users"
STG_TRANSACTIONS_PATH = f"{SILVER_OFFLINE_DIR}/stg_transactions"
STG_CATEGORIES_PATH = f"{SILVER_OFFLINE_DIR}/stg_categories"
STG_EVENTS_PATH = f"{SILVER_ONLINE_DIR}/stg_events"


offline_30d_source = SparkSource(
    name="offline_30d_source",
    query=f"""
        WITH event_anchor AS (
            SELECT
                event_id,
                user_id,
                CAST(event_ts AS TIMESTAMP) AS event_timestamp,
                CAST(created_ts AS TIMESTAMP) AS created_ts
            FROM delta.`{STG_EVENTS_PATH}`
            WHERE user_id IS NOT NULL
              AND event_ts IS NOT NULL
        ),
        txn_base AS (
            SELECT
                user_id,
                category_id,
                CAST(transaction_ts AS TIMESTAMP) AS transaction_ts,
                CAST(amount AS DOUBLE) AS amount,
                CASE WHEN COALESCE(is_recurring, FALSE) THEN 1 ELSE 0 END AS recurring_flag
            FROM delta.`{STG_TRANSACTIONS_PATH}`
            WHERE user_id IS NOT NULL
              AND transaction_ts IS NOT NULL
              AND amount IS NOT NULL
        ),
        top_category AS (
            SELECT
                anchor.event_id,
                cat.category_name,
                ROW_NUMBER() OVER (
                    PARTITION BY anchor.event_id
                    ORDER BY SUM(ABS(txn.amount)) DESC, cat.category_name ASC
                ) AS category_rank
            FROM event_anchor anchor
            LEFT JOIN txn_base txn
                ON anchor.user_id = txn.user_id
               AND txn.transaction_ts BETWEEN anchor.event_timestamp - INTERVAL 30 DAYS AND anchor.event_timestamp
               AND txn.amount < 0
            LEFT JOIN delta.`{STG_CATEGORIES_PATH}` cat
                ON txn.category_id = cat.category_id
            GROUP BY anchor.event_id, cat.category_name
        )
        SELECT
            anchor.user_id,
            anchor.event_timestamp,
            anchor.created_ts,
            CAST(COALESCE(SUM(CASE WHEN txn.amount < 0 THEN ABS(txn.amount) ELSE 0 END), 0.0) AS FLOAT) AS f_user_total_spend_30d,
            CAST(COALESCE(AVG(CASE WHEN txn.amount < 0 THEN ABS(txn.amount) END), 0.0) AS FLOAT) AS f_user_avg_txn_amount_30d,
            CAST(COALESCE(COUNT(DISTINCT CASE WHEN txn.amount < 0 THEN txn.category_id END), 0) AS BIGINT) AS f_user_distinct_categories_30d,
            COALESCE(MAX(CASE WHEN top_category.category_rank = 1 THEN top_category.category_name END), 'unknown') AS f_user_top_category_30d,
            CAST(
                COALESCE(
                    SUM(txn.recurring_flag) / NULLIF(COUNT(txn.user_id), 0),
                    0.0
                ) AS FLOAT
            ) AS f_user_recurring_txn_ratio_30d
        FROM event_anchor anchor
        LEFT JOIN txn_base txn
            ON anchor.user_id = txn.user_id
           AND txn.transaction_ts BETWEEN anchor.event_timestamp - INTERVAL 30 DAYS AND anchor.event_timestamp
        LEFT JOIN top_category
            ON anchor.event_id = top_category.event_id
        GROUP BY anchor.event_id, anchor.user_id, anchor.event_timestamp, anchor.created_ts
    """,
    timestamp_field="event_timestamp",
    created_timestamp_column="created_ts",
)

streaming_1h_source = SparkSource(
    name="streaming_1h_source",
    query=f"""
        WITH event_anchor AS (
            SELECT
                event_id,
                user_id,
                CAST(event_ts AS TIMESTAMP) AS event_timestamp,
                CAST(created_ts AS TIMESTAMP) AS created_ts
            FROM delta.`{STG_EVENTS_PATH}`
            WHERE user_id IS NOT NULL
              AND event_ts IS NOT NULL
        ),
        stream_base AS (
            SELECT
                user_id,
                event_type,
                CAST(event_ts AS TIMESTAMP) AS event_timestamp,
                CAST(amount AS DOUBLE) AS amount,
                CAST(late_arrival_flag AS BIGINT) AS late_arrival_flag,
                CAST(burst_flag AS BIGINT) AS burst_flag
            FROM delta.`{STG_EVENTS_PATH}`
            WHERE user_id IS NOT NULL
              AND event_ts IS NOT NULL
        )
        SELECT
            anchor.user_id,
            anchor.event_timestamp,
            anchor.created_ts,
            CAST(COALESCE(SUM(CASE WHEN stream.event_type = 'transaction_created' THEN 1 ELSE 0 END), 0) AS BIGINT) AS f_stream_txn_count_1h,
            CAST(COALESCE(SUM(CASE WHEN stream.event_type = 'transaction_created' THEN ABS(COALESCE(stream.amount, 0.0)) ELSE 0.0 END), 0.0) AS FLOAT) AS f_stream_total_spend_1h,
            CAST(COALESCE(SUM(CASE WHEN stream.event_type = 'budget_exceeded' THEN 1 ELSE 0 END), 0) AS BIGINT) AS f_stream_budget_exceeded_count_1h,
            CAST(COALESCE(MAX(COALESCE(stream.burst_flag, 0)), 0) AS BIGINT) AS f_stream_burst_activity_flag,
            CAST(
                COALESCE(
                    SUM(CASE WHEN stream.event_type = 'category_edited' THEN 1 ELSE 0 END)
                    / NULLIF(SUM(CASE WHEN stream.event_type = 'transaction_created' THEN 1 ELSE 0 END), 0),
                    0.0
                ) AS FLOAT
            ) AS f_stream_category_edit_rate_1h
        FROM event_anchor anchor
        LEFT JOIN stream_base stream
            ON anchor.user_id = stream.user_id
           AND stream.event_timestamp BETWEEN anchor.event_timestamp - INTERVAL 1 HOUR AND anchor.event_timestamp
        GROUP BY anchor.event_id, anchor.user_id, anchor.event_timestamp, anchor.created_ts
    """,
    timestamp_field="event_timestamp",
    created_timestamp_column="created_ts",
)

unified_feature_source = SparkSource(
    name="unified_feature_source",
    query=f"""
        WITH event_anchor AS (
            SELECT
                event_id,
                user_id,
                CAST(event_ts AS TIMESTAMP) AS event_timestamp,
                CAST(created_ts AS TIMESTAMP) AS created_ts
            FROM delta.`{STG_EVENTS_PATH}`
            WHERE user_id IS NOT NULL
              AND event_ts IS NOT NULL
        ),
        txn_base AS (
            SELECT
                user_id,
                category_id,
                CAST(transaction_ts AS TIMESTAMP) AS transaction_ts,
                CAST(amount AS DOUBLE) AS amount,
                CASE WHEN COALESCE(is_recurring, FALSE) THEN 1 ELSE 0 END AS recurring_flag
            FROM delta.`{STG_TRANSACTIONS_PATH}`
            WHERE user_id IS NOT NULL
              AND transaction_ts IS NOT NULL
              AND amount IS NOT NULL
        ),
        stream_base AS (
            SELECT
                user_id,
                event_type,
                CAST(event_ts AS TIMESTAMP) AS stream_event_ts,
                CAST(amount AS DOUBLE) AS amount,
                CAST(burst_flag AS BIGINT) AS burst_flag
            FROM delta.`{STG_EVENTS_PATH}`
            WHERE user_id IS NOT NULL
              AND event_ts IS NOT NULL
        ),
        top_category AS (
            SELECT
                anchor.event_id,
                cat.category_name,
                ROW_NUMBER() OVER (
                    PARTITION BY anchor.event_id
                    ORDER BY SUM(ABS(txn.amount)) DESC, cat.category_name ASC
                ) AS category_rank
            FROM event_anchor anchor
            LEFT JOIN txn_base txn
                ON anchor.user_id = txn.user_id
               AND txn.transaction_ts BETWEEN anchor.event_timestamp - INTERVAL 30 DAYS AND anchor.event_timestamp
               AND txn.amount < 0
            LEFT JOIN delta.`{STG_CATEGORIES_PATH}` cat
                ON txn.category_id = cat.category_id
            GROUP BY anchor.event_id, cat.category_name
        ),
        offline_agg AS (
            SELECT
                anchor.event_id,
                anchor.user_id,
                anchor.event_timestamp,
                anchor.created_ts,
                CAST(COALESCE(SUM(CASE WHEN txn.amount < 0 THEN ABS(txn.amount) ELSE 0 END), 0.0) AS FLOAT) AS f_user_total_spend_30d,
                CAST(COALESCE(AVG(CASE WHEN txn.amount < 0 THEN ABS(txn.amount) END), 0.0) AS FLOAT) AS f_user_avg_txn_amount_30d,
                CAST(COALESCE(COUNT(DISTINCT CASE WHEN txn.amount < 0 THEN txn.category_id END), 0) AS BIGINT) AS f_user_distinct_categories_30d,
                COALESCE(MAX(CASE WHEN top_category.category_rank = 1 THEN top_category.category_name END), 'unknown') AS f_user_top_category_30d,
                CAST(
                    COALESCE(
                        SUM(txn.recurring_flag) / NULLIF(COUNT(txn.user_id), 0),
                        0.0
                    ) AS FLOAT
                ) AS f_user_recurring_txn_ratio_30d
            FROM event_anchor anchor
            LEFT JOIN txn_base txn
                ON anchor.user_id = txn.user_id
               AND txn.transaction_ts BETWEEN anchor.event_timestamp - INTERVAL 30 DAYS AND anchor.event_timestamp
            LEFT JOIN top_category
                ON anchor.event_id = top_category.event_id
            GROUP BY anchor.event_id, anchor.user_id, anchor.event_timestamp, anchor.created_ts
        ),
        stream_agg AS (
            SELECT
                anchor.event_id,
                CAST(COALESCE(SUM(CASE WHEN stream.event_type = 'transaction_created' THEN 1 ELSE 0 END), 0) AS BIGINT) AS f_stream_txn_count_1h,
                CAST(COALESCE(SUM(CASE WHEN stream.event_type = 'transaction_created' THEN ABS(COALESCE(stream.amount, 0.0)) ELSE 0.0 END), 0.0) AS FLOAT) AS f_stream_total_spend_1h,
                CAST(COALESCE(SUM(CASE WHEN stream.event_type = 'budget_exceeded' THEN 1 ELSE 0 END), 0) AS BIGINT) AS f_stream_budget_exceeded_count_1h,
                CAST(COALESCE(MAX(COALESCE(stream.burst_flag, 0)), 0) AS BIGINT) AS f_stream_burst_activity_flag,
                CAST(
                    COALESCE(
                        SUM(CASE WHEN stream.event_type = 'category_edited' THEN 1 ELSE 0 END)
                        / NULLIF(SUM(CASE WHEN stream.event_type = 'transaction_created' THEN 1 ELSE 0 END), 0),
                        0.0
                    ) AS FLOAT
                ) AS f_stream_category_edit_rate_1h
            FROM event_anchor anchor
            LEFT JOIN stream_base stream
                ON anchor.user_id = stream.user_id
               AND stream.stream_event_ts BETWEEN anchor.event_timestamp - INTERVAL 1 HOUR AND anchor.event_timestamp
            GROUP BY anchor.event_id
        )
        SELECT
            offline_agg.user_id,
            offline_agg.event_timestamp,
            offline_agg.created_ts,
            offline_agg.f_user_total_spend_30d,
            offline_agg.f_user_avg_txn_amount_30d,
            offline_agg.f_user_distinct_categories_30d,
            offline_agg.f_user_top_category_30d,
            offline_agg.f_user_recurring_txn_ratio_30d,
            COALESCE(stream_agg.f_stream_txn_count_1h, 0) AS f_stream_txn_count_1h,
            COALESCE(stream_agg.f_stream_total_spend_1h, 0.0) AS f_stream_total_spend_1h,
            COALESCE(stream_agg.f_stream_budget_exceeded_count_1h, 0) AS f_stream_budget_exceeded_count_1h,
            COALESCE(stream_agg.f_stream_burst_activity_flag, 0) AS f_stream_burst_activity_flag,
            COALESCE(stream_agg.f_stream_category_edit_rate_1h, 0.0) AS f_stream_category_edit_rate_1h
        FROM offline_agg
        LEFT JOIN stream_agg
            ON offline_agg.event_id = stream_agg.event_id
    """,
    timestamp_field="event_timestamp",
    created_timestamp_column="created_ts",
)


offline_30d_fv = FeatureView(
    name="user_offline_30d_features",
    entities=[user],
    ttl=timedelta(days=30),
    schema=[
        Field(name="f_user_total_spend_30d", dtype=Float32),
        Field(name="f_user_avg_txn_amount_30d", dtype=Float32),
        Field(name="f_user_distinct_categories_30d", dtype=Int64),
        Field(name="f_user_top_category_30d", dtype=String),
        Field(name="f_user_recurring_txn_ratio_30d", dtype=Float32),
    ],
    online=True,
    source=offline_30d_source,
    tags={"team": "pfip", "window": "30d", "layer": "silver_feature_source"},
)

streaming_1h_fv = FeatureView(
    name="user_streaming_1h_features",
    entities=[user],
    ttl=timedelta(hours=1),
    schema=[
        Field(name="f_stream_txn_count_1h", dtype=Int64),
        Field(name="f_stream_total_spend_1h", dtype=Float32),
        Field(name="f_stream_budget_exceeded_count_1h", dtype=Int64),
        Field(name="f_stream_burst_activity_flag", dtype=Int64),
        Field(name="f_stream_category_edit_rate_1h", dtype=Float32),
    ],
    online=True,
    source=streaming_1h_source,
    tags={"team": "pfip", "window": "1h", "layer": "silver_feature_source"},
)

user_unified_fv = FeatureView(
    name="user_unified_features",
    entities=[user],
    ttl=timedelta(hours=1),
    schema=[
        Field(name="f_user_total_spend_30d", dtype=Float32),
        Field(name="f_user_avg_txn_amount_30d", dtype=Float32),
        Field(name="f_user_distinct_categories_30d", dtype=Int64),
        Field(name="f_user_top_category_30d", dtype=String),
        Field(name="f_user_recurring_txn_ratio_30d", dtype=Float32),
        Field(name="f_stream_txn_count_1h", dtype=Int64),
        Field(name="f_stream_total_spend_1h", dtype=Float32),
        Field(name="f_stream_budget_exceeded_count_1h", dtype=Int64),
        Field(name="f_stream_burst_activity_flag", dtype=Int64),
        Field(name="f_stream_category_edit_rate_1h", dtype=Float32),
    ],
    online=True,
    source=unified_feature_source,
    tags={"team": "pfip", "window": "30d_1h", "layer": "silver_feature_source"},
)

user_finance_service_v1 = FeatureService(
    name="user_finance_service_v1",
    features=[offline_30d_fv, streaming_1h_fv, user_unified_fv],
)
