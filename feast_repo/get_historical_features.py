from datetime import timedelta

import pandas as pd
from feast import FeatureStore

from spark_utils import SILVER_ONLINE_DIR, build_spark


REPO_PATH = "."
ENTITY_LIMIT = 5


def load_entity_df():
    spark = build_spark("feast-historical-entities")
    try:
        events_df = (
            spark.read.format("delta").load(f"{SILVER_ONLINE_DIR}/stg_events")
            .selectExpr("user_id", "CAST(event_ts AS TIMESTAMP) AS event_timestamp")
            .where("user_id IS NOT NULL AND event_ts IS NOT NULL")
            .orderBy("event_timestamp", ascending=False)
            .limit(ENTITY_LIMIT)
            .toPandas()
        )
    finally:
        spark.stop()

    events_df["event_timestamp"] = pd.to_datetime(events_df["event_timestamp"], utc=True) + timedelta(minutes=1)
    return events_df[["user_id", "event_timestamp"]]


store = FeatureStore(repo_path=REPO_PATH)
entity_df = load_entity_df()

print("--- Historical features for training ---")
training_df = store.get_historical_features(
    entity_df=entity_df,
    features=store.get_feature_service("user_finance_service_v1"),
).to_df()
print(training_df.head())
