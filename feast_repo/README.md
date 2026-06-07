# Feast repo for PFIP features

This Feast repository computes feature values directly from the `stg_*` Delta
tables in MinIO through Spark SQL and materializes the latest values into
PostgreSQL as the online store.

## Prerequisites

- PostgreSQL is running from `Personal-Finance-Intelligence-Platform/docker-compose.yaml`
- `stg_*` Delta tables already exist in MinIO:
  - `s3a://pfip/silver/offline/stg_users`
  - `s3a://pfip/silver/offline/stg_transactions`
  - `s3a://pfip/silver/offline/stg_categories`
  - `s3a://pfip/silver/online/stg_events`
- Install Feast with Spark and Postgres support:

```bash
pip install "feast[spark,postgres]"
```

## Repo layout

- `feature_store.yaml` — Feast offline/online store config
- `feature_definitions.py` — entity, Spark SQL sources over `stg_*`, feature views, feature service
- `data/registry.db` — local Feast registry file
- `spark_utils.py` — shared Spark config for MinIO + Delta Lake
- `../feast_apply.py` — register definitions
- `../materialize.py` — load latest features into Feast online store
- `get_historical_features.py` — sample training retrieval
- `get_online_features.py` — sample online retrieval

## Usage

```bash
cd Personal-Finance-Intelligence-Platform/feast_repo
python ../feast_apply.py
python ../materialize.py
python get_historical_features.py
python get_online_features.py
```

## Feature windows

- Offline transactional features use a rolling `30 day` window from `stg_transactions`
- Streaming event features use a rolling `1 hour` window from `stg_events`
