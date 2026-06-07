from datetime import datetime, timezone, timedelta

from feast import FeatureStore

from feast_repo.spark_utils import SILVER_ONLINE_DIR, build_spark

REPO_PATH = "./feast_repo"


def get_materialization_range():
    spark = build_spark("feast-materialize-range")
    try:
        feature_max = (
            spark.read.format("delta").load(f"{SILVER_ONLINE_DIR}/stg_events")
            .selectExpr("max(CAST(event_ts AS TIMESTAMP)) as max_ts")
            .collect()[0]
        )
    finally:
        spark.stop()

    max_candidates = [value for value in [feature_max["max_ts"]] if value is not None]

    if not max_candidates:
        now = datetime.now(timezone.utc)
        return now, now

    # start_ts = min(min_candidates)
    end_ts = max(max_candidates)
    start_ts = end_ts - timedelta(days=30)

    # if start_ts.tzinfo is None:
    #     start_ts = start_ts.replace(tzinfo=timezone.utc)
    if end_ts.tzinfo is None:
        end_ts = end_ts.replace(tzinfo=timezone.utc)

    return start_ts, end_ts


store = FeatureStore(repo_path=REPO_PATH)
start_ts, end_ts = get_materialization_range()

print("--- Materialize features into Feast online store ---")
print(f"Start: {start_ts.isoformat()}")
print(f"End:   {end_ts.isoformat()}")
store.materialize(start_date=start_ts, end_date=end_ts)
