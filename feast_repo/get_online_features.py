from feast import FeatureStore

from spark_utils import SILVER_ONLINE_DIR, build_spark


REPO_PATH = "."
ENTITY_LIMIT = 5


def load_entity_rows():
    spark = build_spark("feast-online-entities")
    try:
        events_df = (
            spark.read.format("delta").load(f"{SILVER_ONLINE_DIR}/stg_events")
            .selectExpr("user_id", "CAST(event_ts AS TIMESTAMP) AS event_timestamp")
            .where("user_id IS NOT NULL AND event_ts IS NOT NULL")
            .orderBy("event_timestamp", ascending=False)
            .dropDuplicates(["user_id"])
            .limit(ENTITY_LIMIT)
            .toPandas()
        )
    finally:
        spark.stop()

    return [{"user_id": user_id} for user_id in events_df["user_id"].tolist()]


store = FeatureStore(repo_path=REPO_PATH)
entity_rows = load_entity_rows()

print("--- Online features ---")
returned_features = store.get_online_features(
    features=store.get_feature_service("user_finance_service_v1"),
    entity_rows=entity_rows,
).to_dict()

for key, value in sorted(returned_features.items()):
    print(key, ":", value)
