# Personal Finance Intelligence Platform — Consolidated Report

## 1. Scope and assumptions
The report describes the project as implemented in code, plus the architecture and table design shown in `architecture.jpg` and `db.png`.

---

## 2. Domain overview

This project simulates a **personal finance intelligence platform**

Its purpose is to generate and process:

- **Offline historical/reference data** for personal finance entities
- **Streaming user finance events** for near-real-time processing
- **Silver standardized datasets** in a lakehouse layout on MinIO/Delta
- **Gold warehouse tables** in PostgreSQL
- **Feature store definitions and materialization** using Feast

At a high level, the implemented flow is:

1. Generate offline data and streaming events locally.
2. Load offline data and streaming data into **Bronze** Delta tables on MinIO.
3. Transform Bronze into **Silver** standardized datasets.
   - Spark handles offline Silver tables.
   - Flink handles online streaming Silver tables and event metrics.
4. Build **Gold** dimensions, facts, and OBT tables in PostgreSQL.
5. Define and materialize user-level features in Feast.

From `architecture.jpg`, the implemented architecture is effectively:

- Offline source -> MinIO -> Spark -> curated storage -> PostgreSQL Gold
- Streaming source -> Kafka -> Flink -> curated storage -> PostgreSQL / Feast
- Silver data -> Spark SQL sources for Feast -> online feature store materialization

This version is a script-driven pipeline.

---

## 3. Source data profile

This section corresponds to the “input data profile” requested by the 02 sample.

### 3.1 Offline datasets

The project generates these offline datasets:

| Dataset | Grain | Main keys / important columns |
|---|---|---|
| `users` | one row per user | `user_id`, `name`, `city`, `birthday`, `gender`, `email`, `income_range`, `created_ts` |
| `linked_accounts` | one row per linked financial account | `account_id`, `user_id`, `account_type`, `provider`, `currency`, `created_ts` |
| `categories` | one row per spending/income category | `category_id`, `category_name`, `created_ts` |
| `merchants` | one row per merchant | `merchant_id`, `merchant_name`, `categories`, `is_online`, `created_ts` |
| `transactions` | one row per financial transaction | `transaction_id`, `user_id`, `account_id`, `merchant_id`, `transaction_ts`, `category_id`, `amount`, `is_recurring`, `payment_method`, `transaction_date` |
| `budgets` | one row per user/category/month budget | `budget_id`, `user_id`, `category_id`, `budget_month`, `limit_amount`, `created_ts` |

### 3.2 Streaming dataset

The project generates one unified streaming dataset:

| Dataset | Grain | Main keys / important columns |
|---|---|---|
| `events.json` / Kafka topic events | one row per event | `event_id`, `event_type`, `event_ts`, `created_ts`, `user_id`, `session_id`, `device_type`, optional transaction/account/budget fields |

Implemented event types:

- `transaction_created`
- `category_edited`
- `budget_created`
- `budget_exceeded`
- `account_linked`

### 3.3 Data volume

Based on `generator_config.yaml`:

- Users: `120,000`
- Merchants: `50,000`
- Transactions: `100,000` base rows over `45` days
- Duplicate transaction injection: `2%`
- History window: `45` days ending at `2026-01-01`

Approximate daily offline transaction volume:

- `100,000 / 45 ~= 2,222` base transactions/day
- With 2% duplicates injected, stored transaction rows are slightly higher

Approximate additional dataset scale:

- Linked accounts: roughly `1–3` accounts per user, so this is a medium-large dimension
- Budgets: monthly per user for selected categories, so this is significantly larger than transactions

### 3.4 Data velocity

Configured streaming velocity:

- Baseline: `100` events/minute
- Burst windows: `11:30–11:50` and `19:30–19:50`
- Burst multiplier: `30x`
- Stream activity window: `24` hours/day in current config

This means the project supports both steady event flow and strong burst behavior.

### 3.5 Data characteristics and known issues

The generator intentionally injects realistic data issues.

#### Offline issues implemented

- **Skew**
  - `75%` of users are pushed into the configured top income segment (`5M_to_15M`)
  - `70%` of transactions are concentrated in top categories such as food, shopping, and transfer
- **High cardinality**
  - `user_id`, `account_id`, `merchant_id`, `transaction_id`, and `budget_id` are high-cardinality identifiers
- **Schema evolution**
  - For the oldest `60%` of the transaction timeline, `is_recurring` and `payment_method` are intentionally null
- **Duplicates**
  - `2%` duplicate transactions are injected by re-appending the same `transaction_id`
- **Data standardization issues**
  - Case noise, whitespace noise, and formatted amount strings are injected and later normalized in Silver

#### Streaming issues implemented

- **Bursts** via configured burst windows and `30x` volume multiplier
- **Late arrivals** with configured rate `12%`
- **Duplicate events** at `1.5%`
- **Event-time vs created-time mismatch** via `event_ts` and `created_ts`

---

## 4. Data generator design (equivalent to sample 01)

## 4.1 Offline dataset design

### Offline entities produced

- `users`
- `linked_accounts`
- `categories`
- `merchants`
- `transactions`
- `budgets`

### Offline storage format

The generator writes offline outputs under `output/offline` using **Parquet**.

Observed design intent:

- Reference datasets are stored as Parquet files.
- Budget data is written in a partitioned directory layout by `budget_month`.

### Offline quality and realism design

The project intentionally includes:

- skewed business distributions
- schema evolution/nulls over older history
- duplicates
- noisy text formatting
- numeric strings requiring parsing

## 4.2 Streaming dataset design

### Streaming schema

Main columns:

- `event_id`
- `event_type`
- `event_ts`
- `created_ts`
- `user_id`
- `session_id`
- `device_type`
- optional business fields such as `transaction_id`, `account_id`, `amount`, `category_id`, `merchant_id`, `budget_id`, `limit_amount`, `account_type`, `provider`

### Streaming output format

- Local generated format: JSON lines in `output/streaming/events.json`
- Operational transport: Kafka topic `pf_user_events`

## 4.3 Bronze ingestion

The project supports both offline and streaming Bronze ingestion.

### Offline Bronze

`generate_raw.py`:

- reads offline Parquet datasets
- adds ingestion metadata:
  - `ingest_ts`
  - `batch_id`
  - `source_offset`
  - `source_file`
- writes to **Delta** tables on MinIO under `bronze/...`

### Streaming Bronze

`generate_raw_streaming.py`:

- reads generated `events.json`
- adds ingestion metadata
- writes to MinIO Delta under `bronze/streaming_events`

This aligns well with the sample 02 requirement that Bronze should be append-oriented and store ingest metadata.

## 4.4 Silver transformation

### Offline Silver with Spark

`generate_stg_spark_minio.py` transforms Bronze Delta to Silver Delta:

- standardizes names, case, whitespace
- parses formatted amount strings into numeric values
- converts timestamps and dates
- deduplicates by stable keys using latest ingest/event ordering
- writes `stg_*` Delta tables under `silver/offline`

Implemented Silver tables:

- `stg_users`
- `stg_linked_accounts`
- `stg_categories`
- `stg_merchants`
- `stg_transactions`
- `stg_budgets`

### Streaming Silver with Flink

`generate_stg_flink_minio.py`:

- consumes Kafka events from `pf_user_events`
- normalizes text and timestamps
- computes `late_arrival_flag`
- computes `burst_flag`
- deduplicates by `event_id`, keeping latest `created_ts`
- writes curated streaming events to `silver/online/stg_events`
- writes 5-minute aggregated event metrics to `silver/online/stg_event_metrics`

This is a strong implementation of the sample requirement for streaming cleaning, deduplication, and event-time handling.

## 4.5 Feature-oriented generated outputs

The generator itself also contains local feature-building logic for:

- offline 30-day user features
- streaming 1-hour user features
- unified features

In the full project flow, the production-oriented feature definitions are implemented through Feast over Silver tables.

## 4.6 Quality report support

`generator.py` includes a quality-report function that can report:

- duplicate rate
- income skew
- category skew
- schema evolution nulls
- late-arrival counts
- burst characteristics

So the project can meaningfully answer the 01 sample’s “quality report” requirement.

---

## 5. Gold schema design (equivalent to sample 02)

The project’s Gold schema is `gold_finance` in PostgreSQL.

Naming pattern actually implemented:

- dimensions: `dim_*`
- facts: `fact_*`
- OBT: `obt_*`

This is directly analogous to the sample’s requested naming convention.

## 5.1 Dimension tables

Implemented dimensions from `generate_dim_fact_postgres.py` and `db.png`:

| Dimension | Grain | Business key | Notes |
|---|---|---|---|
| `dim_users` | one row per user | `user_id` | user demographics and income segment |
| `dim_linked_accounts` | one row per account | `account_id` | linked financial account profile |
| `dim_merchant` | one row per merchant | `merchant_id` | merchant category and online flag |
| `dim_category` | one row per category | `category_id` | finance category lookup |
| `dim_date` | one row per calendar date | `date_key` | calendar/date analysis table |
| `dim_payment_method` | one row per payment method | `payment_method` | normalized payment method lookup |

### SCD strategy

The project includes SCD2-style columns on several dimensions:

- `valid_from_ts`
- `valid_to_ts`
- `is_current`

## 5.2 Fact tables

Implemented facts:

| Fact | Grain | Keys | Measures |
|---|---|---|---|
| `fact_transaction` | one row per transaction | user, account, merchant, category, date, payment method | `amount`, `is_recurring` |
| `fact_budget` | one row per budget definition | user, category, budget month date | `limit_month` |

### Fact loading behavior

The Gold fact build:

- maps business keys from Silver into surrogate keys from dimensions
- derives `transaction_date_key` and `budget_month_date_key`
- enforces required foreign keys before loading
- upserts into PostgreSQL using `ON CONFLICT`

### Handling of data issues

The project does address several sample 02 concerns:

- **Deduplication** is handled earlier in Silver before Gold load
- **Schema evolution** is handled through Silver normalization and defaulting, especially for `payment_method` and `is_recurring`
- **Referential consistency** is handled by mapping to dimension surrogate keys and dropping invalid rows before fact load

## 5.3 OBT design

Implemented OBT:

| OBT | Grain | Purpose |
|---|---|---|
| `obt_user_transaction` | one row per transaction | denormalized finance transaction analytics |

Key columns in the OBT include:

- transaction date attributes
- user profile attributes
- account attributes
- merchant attributes
- transaction amount
- recurring flag

This table is the finance equivalent of the sample’s `obt_order_performance` and is appropriate for BI/reporting queries.

---

## 6. Refresh strategy and data quality plan

## 6.1 Refresh model currently implemented

The project runs as a manual/scripted sequence documented in `how_to_run.txt`:

1. `docker compose up -d`
2. `python generator.py`
3. `python init_minio_buckets.py`
4. `python emit_events_to_kafka.py`
5. `python generate_raw.py`
6. `python generate_stg_flink_minio.py`
7. `python generate_stg_spark_minio.py`
8. `python generate_dim_fact_postgre.py` 
9. `python generate_obt_postgre.py`
10. `python feast_apply.py`
11. `python materialize.py`

So the refresh model is:

- generator-driven batch refresh for offline data
- Kafka/Flink-driven streaming ingestion for online Silver
- manual/invoked Gold rebuild and OBT refresh
- manual Feast apply/materialization

## 6.2 SLA targets the project can reasonably claim

Because orchestration and monitoring are not implemented, these should be treated as **design targets**, not guaranteed measured SLAs.

Reasonable targets based on the code design:

- Bronze offline ingestion: within a single batch run
- Silver offline refresh: batch-driven after Bronze load
- Silver streaming refresh: near-real-time micro-batch behavior through Flink windows
- Gold refresh: on-demand/manual batch
- Feature materialization: on-demand/manual batch

A conservative documented target would be:

- Bronze/Silver batch freshness: `<= 30–60 minutes` after a manual run starts
- Streaming Silver freshness: `<= 5–15 minutes`
- Gold freshness: `<= 30–60 minutes` after upstream Silver completion
- Feature freshness: `<= 15–60 minutes` depending on offline vs streaming feature set

## 6.3 Data quality checks currently implemented

The project implements meaningful validation, especially in Gold loading:

- required-column checks
- null checks on required fields
- duplicate checks on business keys
- dedup in Silver using window ordering
- key mapping to dimensions before fact load

Streaming quality logic also includes:

- late-arrival detection
- burst detection
- dedup by `event_id`
---

## 7. Feature store design

## 7.1 Feature entity

- Entity: `user`
- Join key: `user_id`

## 7.2 Implemented feature views

From `feast_repo/feature_definitions.py`, the project defines:

### `user_offline_30d_features`

Grain:

- `user_id`, `event_timestamp`

Features:

- `f_user_total_spend_30d`
- `f_user_avg_txn_amount_30d`
- `f_user_distinct_categories_30d`
- `f_user_top_category_30d`
- `f_user_recurring_txn_ratio_30d`

### `user_streaming_1h_features`

Grain:

- `user_id`, `event_timestamp`

Features:

- `f_stream_txn_count_1h`
- `f_stream_total_spend_1h`
- `f_stream_budget_exceeded_count_1h`
- `f_stream_burst_activity_flag`
- `f_stream_category_edit_rate_1h`

### `user_unified_features`

Grain:

- `user_id`, `event_timestamp`

Features:

- all offline 30-day features above
- all streaming 1-hour features above

## 7.3 Point-in-time correctness

This is one of the stronger parts of the implementation.

The Feast sources use:

- `timestamp_field = event_timestamp`
- `created_timestamp_column = created_ts`

This supports:

- point-in-time correct historical feature retrieval
- dedup/record recency handling
- online/offline feature consistency patterns

## 7.4 Feature refresh and materialization

The project supports:

- `feast apply` for registering entities, views, and services
- `materialize.py` for materializing a recent feature range into the online store
- historical feature retrieval via `get_historical_features.py`
- online feature retrieval via `get_online_features.py`

Compared with the sample 02 file, the feature design is implemented, but with finance-specific windows:

- **30-day offline window**, not 90-day
- **1-hour streaming window**, not 30m/60m mixed windows

That is still a valid equivalent answer for what this project can support.

---

## 8. Pipeline design and implementation summary

This section answers the 02 sample’s required pipeline coverage, limited to what the project currently implements.

## 8.1 Bronze pipelines

Implemented:

- offline Bronze load to MinIO Delta via `generate_raw.py`
- streaming Bronze load from generated JSON via `generate_raw_streaming.py`

Characteristics:

- ingest metadata is added
- Delta format is used on object storage
- append-style write intent is present

## 8.2 Silver pipelines

Implemented:

- Spark batch Silver pipeline for offline tables
- Flink streaming Silver pipeline for events and event metrics

Characteristics:

- standardization
- parsing
- deduplication
- timestamp handling
- event flags for streaming anomalies

## 8.3 Gold pipelines

Implemented:

- Gold dimension and fact build into PostgreSQL via `generate_dim_fact_postgres.py`
- OBT build via `generate_obt_postgre.py`

Characteristics:

- schema creation DDL included
- upsert/merge behavior via PostgreSQL `ON CONFLICT`
- index creation for core access paths

## 8.4 Feature pipelines

Implemented:

- Feast definitions over Silver data
- apply, historical retrieval, online retrieval, and materialization scripts

Characteristics:

- feature computation is sourced from Silver Delta tables
- offline and streaming features are unified under a feature service

## 8.5 Dependencies and execution order

Dependencies are implicit and manual:

1. Generate source data
2. Initialize object storage
3. Publish/emit streaming events
4. Build Bronze
5. Build Silver offline and online
6. Build Gold
7. Build OBT
8. Register and materialize features

## 8.6 Late data and backfill handling

What the project currently supports:

- late-arrival flags in streaming events
- event-time plus created-time logic in Flink and Feast sources

---

## 9. Warehouse and storage optimization

The project does implement some optimization decisions that can be documented.

## 9.1 Bronze and Silver storage choices

Implemented optimization:

- Bronze and Silver are stored in **Delta format on MinIO**

Why this helps:

- cheaper object-storage-oriented layout
- easier incremental writes
- better fit for Spark/Flink processing than plain raw files only

This matches the sample requirement that Bronze and Silver use a lakehouse-style storage layer.

## 9.2 Dedup and standardized Silver tables

Implemented optimization:

- clean once in Silver, then build Gold from standardized tables

Why this helps:

- reduces repeated parsing and cleanup in downstream queries
- makes Gold loading simpler and safer
- improves reusability for Feast and analytics

## 9.3 Gold indexing

Implemented indexes in PostgreSQL:

- `idx_fact_transaction_user_date`
- `idx_fact_transaction_account_date`
- `idx_fact_budget_user_month`
- `idx_obt_user_transaction_date`
- `idx_obt_user_transaction_user_date`

Why this helps:

- improves date-range and user-centric analytic lookups
- supports common OBT filtering patterns

## 9.4 Partitioning and clustering

Implemented/observed:

- Delta writes for streaming events and metrics partition by event-related date columns
- offline Parquet/Delta layout includes time-based organization

## 9.5 Suggested optimization write-up for this project

A truthful optimization write-up for the current project would be:

- Workload: user/date transaction analytics and OBT reporting queries
- Bottleneck: repeated joins and date filtering over normalized Gold tables
- Optimization applied: create `obt_user_transaction` plus PostgreSQL indexes on user/date and date columns
- Result: expected lower query complexity and faster dashboard-style access
- Trade-off: duplicated storage and extra refresh step for the OBT

---

