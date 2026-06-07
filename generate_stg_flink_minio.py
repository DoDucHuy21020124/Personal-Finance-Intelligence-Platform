from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml
from deltalake.writer import write_deltalake
from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedProcessFunction,
    ProcessAllWindowFunction,
    ProcessWindowFunction,
    RuntimeContext,
)
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import (
    Time,
    TumblingEventTimeWindows,
    TumblingProcessingTimeWindows,
)


BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "generator_config.yaml"
JAR_PATH = BASE_DIR / "jars" / "flink-sql-connector-kafka-4.0.1-2.0.jar"

BUCKET = "pfip"
MINIO_ENDPOINT = "localhost:9094"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "pf_user_events"
KAFKA_GROUP_ID = "pfip-stg-flink"
KAFKA_STARTING_OFFSETS = "earliest"

WINDOW_MINUTES = 5
OUT_OF_ORDERNESS_SECONDS = 5
DELTA_BATCH_SECONDS = 15
CHECKPOINT_INTERVAL_MS = 10000
FLINK_PARALLELISM = 1
DEDUP_WAIT_SECONDS = 15

SILVER_ONLINE_DIR = f"s3://{BUCKET}/silver/online"
STG_EVENTS_DELTA_PATH = f"{SILVER_ONLINE_DIR}/stg_events"
STG_EVENT_METRICS_DELTA_PATH = f"{SILVER_ONLINE_DIR}/stg_event_metrics"

EVENT_TUPLE_TYPE = Types.ROW_NAMED(
    [
        "event_id",
        "event_type",
        "event_ts",
        "created_ts",
        "user_id",
        "session_id",
        "device_type",
        "transaction_id",
        "account_id",
        "amount",
        "category_id",
        "merchant_id",
        "budget_id",
        "limit_amount",
        "account_type",
        "provider",
        "late_arrival_flag",
        "burst_flag",
    ],
    [
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.DOUBLE(),
        Types.STRING(),
        Types.STRING(),
        Types.STRING(),
        Types.DOUBLE(),
        Types.STRING(),
        Types.STRING(),
        Types.INT(),
        Types.INT(),
    ],
)

METRIC_INPUT_TYPE = Types.ROW_NAMED(
    ["event_type", "user_id", "amount", "late_arrival_flag", "burst_flag"],
    [Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.INT(), Types.INT()],
)

METRIC_OUTPUT_TYPE = Types.STRING()


def load_config(path: Path):
    with open(path, "r", encoding="utf-8") as file:
        return yaml.safe_load(file)


def parse_burst_windows(window_specs: list[str]):
    windows = []
    for spec in window_specs:
        start_text, end_text = spec.split("-", 1)
        start_hour, start_minute = map(int, start_text.split(":"))
        end_hour, end_minute = map(int, end_text.split(":"))
        windows.append((start_hour * 60 + start_minute, end_hour * 60 + end_minute))
    return windows


CFG = load_config(CONFIG_PATH)
BURST_WINDOWS = parse_burst_windows(CFG.get("burst_windows", []))

def normalize_whitespace(value: str | None):
    if value is None:
        return None
    return " ".join(str(value).strip().split())


def normalize_lower(value: str | None):
    if value is None:
        return None
    normalized = normalize_whitespace(value)
    return normalized.lower() if normalized else None


def parse_iso_timestamp(value: str | None):
    if value is None:
        return None
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc)


def to_iso_timestamp(value: datetime | None):
    return value.isoformat() if value is not None else None


def in_burst_window(event_ts: datetime | None):
    if event_ts is None:
        return 0
    minute_of_day = event_ts.hour * 60 + event_ts.minute
    return int(any(start <= minute_of_day < end for start, end in BURST_WINDOWS))


def clean_event(raw_line: str):
    payload = json.loads(raw_line)

    event_ts = parse_iso_timestamp(payload.get("event_ts"))
    created_ts = parse_iso_timestamp(payload.get("created_ts"))
    amount = payload.get("amount")
    limit_amount = payload.get("limit_amount")

    return {
        "event_id": payload["event_id"],
        "event_type": normalize_lower(payload.get("event_type")) or "unknown",
        "event_ts": to_iso_timestamp(event_ts),
        "created_ts": to_iso_timestamp(created_ts),
        "user_id": payload.get("user_id"),
        "session_id": normalize_whitespace(payload.get("session_id")),
        "device_type": normalize_lower(payload.get("device_type")),
        "transaction_id": payload.get("transaction_id"),
        "account_id": payload.get("account_id"),
        "amount": float(amount) if amount is not None else 0.0,
        "category_id": payload.get("category_id"),
        "merchant_id": payload.get("merchant_id"),
        "budget_id": payload.get("budget_id"),
        "limit_amount": float(limit_amount) if limit_amount is not None else 0.0,
        "account_type": normalize_lower(payload.get("account_type")),
        "provider": normalize_whitespace(payload.get("provider")),
        "late_arrival_flag": int(created_ts is not None and event_ts is not None and created_ts > event_ts),
        "burst_flag": in_burst_window(event_ts),
    }


def event_dict_to_row(event: dict):
    return (
        event["event_id"],
        event["event_type"],
        event["event_ts"],
        event["created_ts"],
        event["user_id"],
        event["session_id"],
        event["device_type"],
        event["transaction_id"],
        event["account_id"],
        event["amount"],
        event["category_id"],
        event["merchant_id"],
        event["budget_id"],
        event["limit_amount"],
        event["account_type"],
        event["provider"],
        event["late_arrival_flag"],
        event["burst_flag"],
    )


def row_to_event_dict(row):
    return {
        "event_id": row[0],
        "event_type": row[1],
        "event_ts": row[2],
        "created_ts": row[3],
        "user_id": row[4],
        "session_id": row[5],
        "device_type": row[6],
        "transaction_id": row[7],
        "account_id": row[8],
        "amount": row[9],
        "category_id": row[10],
        "merchant_id": row[11],
        "budget_id": row[12],
        "limit_amount": row[13],
        "account_type": row[14],
        "provider": row[15],
        "late_arrival_flag": row[16],
        "burst_flag": row[17],
    }


def row_to_metric_dict(metric_json: str):
    return json.loads(metric_json)


def with_ingest_metadata(records: list[dict], batch_id: str, source_name: str):
    ingest_ts = datetime.now(timezone.utc).isoformat()
    enriched = []
    for offset, record in enumerate(records):
        payload = dict(record)
        payload["ingest_ts"] = ingest_ts
        payload["batch_id"] = batch_id
        payload["source_offset"] = offset
        payload["source_name"] = source_name
        enriched.append(payload)
    return enriched


def append_delta_records(records: list[dict], delta_path: str, source_name: str, partition_cols: list[str]):
    if not records:
        return 0

    batch_id = f"{source_name}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
    enriched_records = with_ingest_metadata(records, batch_id=batch_id, source_name=source_name)
    df = pd.DataFrame(enriched_records)

    if "event_ts" in df.columns:
        df["event_date"] = pd.to_datetime(df["event_ts"], utc=True, errors="coerce").dt.strftime("%Y-%m-%d")
    if "window_start" in df.columns:
        df["window_date"] = pd.to_datetime(df["window_start"], utc=True, errors="coerce").dt.strftime("%Y-%m-%d")

    write_deltalake(
        delta_path,
        df,
        mode="append",
        partition_by=partition_cols,
        storage_options={
            "endpoint_url": f"http://{MINIO_ENDPOINT}",
            "access_key_id": MINIO_ACCESS_KEY,
            "secret_access_key": MINIO_SECRET_KEY,
            "allow_http": "true",
        },
    )
    return len(df)


def build_env():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(FLINK_PARALLELISM)
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
    env.get_config().set_auto_watermark_interval(1000)

    if JAR_PATH.exists():
        env.add_jars(f"file://{JAR_PATH.resolve()}")

    return env


def build_kafka_source():
    source_builder = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_value_only_deserializer(SimpleStringSchema())
    )

    if KAFKA_STARTING_OFFSETS == "latest":
        source_builder = source_builder.set_starting_offsets(KafkaOffsetsInitializer.latest())
    else:
        source_builder = source_builder.set_starting_offsets(KafkaOffsetsInitializer.earliest())

    return source_builder.build()


class DeduplicateByEventId(KeyedProcessFunction):
    def open(self, runtime_context: RuntimeContext):
        self.latest_event_state = runtime_context.get_state(
            ValueStateDescriptor("latest_event_json", Types.STRING())
        )
        self.latest_created_ts_state = runtime_context.get_state(
            ValueStateDescriptor("latest_created_ts", Types.STRING())
        )
        self.emit_timer_state = runtime_context.get_state(
            ValueStateDescriptor("emit_timer_ts", Types.LONG())
        )

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        current_created_ts = parse_iso_timestamp(value[3])
        latest_created_ts = parse_iso_timestamp(self.latest_created_ts_state.value())

        if latest_created_ts is None or (
            current_created_ts is not None and current_created_ts >= latest_created_ts
        ):
            self.latest_event_state.update(json.dumps(row_to_event_dict(value), ensure_ascii=False))
            self.latest_created_ts_state.update(value[3])

        next_timer_ts = ctx.timer_service().current_processing_time() + (DEDUP_WAIT_SECONDS * 1000)
        self.emit_timer_state.update(next_timer_ts)
        ctx.timer_service().register_processing_time_timer(next_timer_ts)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        scheduled_timer_ts = self.emit_timer_state.value()
        if scheduled_timer_ts != timestamp:
            return

        latest_event_json = self.latest_event_state.value()
        if latest_event_json is None:
            return

        latest_event = json.loads(latest_event_json)
        yield event_dict_to_row(latest_event)

        self.latest_event_state.clear()
        self.latest_created_ts_state.clear()
        self.emit_timer_state.clear()


class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp: int):
        event_ts = parse_iso_timestamp(value[2])
        return int(event_ts.timestamp() * 1000) if event_ts is not None else 0


class EventMetricAccumulator:
    def __init__(self):
        self.count = 0
        self.total_amount = 0.0
        self.late_arrival_count = 0
        self.burst_event_count = 0
        self.user_ids = set()


class EventMetricAggregate(AggregateFunction):
    def create_accumulator(self):
        return EventMetricAccumulator()

    def add(self, value, accumulator):
        accumulator.count += 1
        accumulator.total_amount += abs(value[2])
        accumulator.late_arrival_count += value[3]
        accumulator.burst_event_count += value[4]
        if value[1] is not None:
            accumulator.user_ids.add(value[1])
        return accumulator

    def get_result(self, accumulator):
        average_amount = round(accumulator.total_amount / accumulator.count, 2) if accumulator.count else 0.0
        return (
            accumulator.count,
            round(accumulator.total_amount, 2),
            average_amount,
            accumulator.late_arrival_count,
            accumulator.burst_event_count,
            len(accumulator.user_ids),
        )

    def merge(self, left, right):
        left.count += right.count
        left.total_amount += right.total_amount
        left.late_arrival_count += right.late_arrival_count
        left.burst_event_count += right.burst_event_count
        left.user_ids |= right.user_ids
        return left


class EventMetricWindow(ProcessWindowFunction):
    def process(self, key, context, elements):
        event_type = key
        count, total_amount, average_amount, late_arrival_count, burst_event_count, distinct_users = list(elements)[0]
        window = context.window()
        yield json.dumps(
            {
                "event_type": event_type,
                "window_start": datetime.fromtimestamp(window.start / 1000, tz=timezone.utc).isoformat(),
                "window_end": datetime.fromtimestamp(window.end / 1000, tz=timezone.utc).isoformat(),
                "event_count": count,
                "total_amount": total_amount,
                "average_amount": average_amount,
                "late_arrival_count": late_arrival_count,
                "burst_event_count": burst_event_count,
                "distinct_users": distinct_users,
            }
        )


class DeltaEventBatchWriter(ProcessAllWindowFunction):
    def process(self, context, elements):
        records = [row_to_event_dict(row) for row in elements]
        written = append_delta_records(
            records=records,
            delta_path=STG_EVENTS_DELTA_PATH,
            source_name="kafka_events",
            partition_cols=["event_type", "event_date"],
        )
        if written:
            yield (
                f"Appended {written} records to {STG_EVENTS_DELTA_PATH} "
                f"for batch window ending {datetime.fromtimestamp(context.window().end / 1000, tz=timezone.utc).isoformat()}"
            )


class DeltaMetricBatchWriter(ProcessAllWindowFunction):
    def process(self, context, elements):
        records = [row_to_metric_dict(metric_json) for metric_json in elements]
        written = append_delta_records(
            records=records,
            delta_path=STG_EVENT_METRICS_DELTA_PATH,
            source_name="kafka_event_metrics",
            partition_cols=["event_type", "window_date"],
        )
        if written:
            yield (
                f"Appended {written} metric rows to {STG_EVENT_METRICS_DELTA_PATH} "
                f"for batch window ending {datetime.fromtimestamp(context.window().end / 1000, tz=timezone.utc).isoformat()}"
            )


def build_pipeline(env: StreamExecutionEnvironment):
    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(OUT_OF_ORDERNESS_SECONDS))
        .with_timestamp_assigner(EventTimestampAssigner())
    )

    raw_stream = env.from_source(
        build_kafka_source(),
        WatermarkStrategy.no_watermarks(),
        "Kafka pf_user_events",
    )

    cleaned_stream = (
        raw_stream
        .map(lambda raw: event_dict_to_row(clean_event(raw)), output_type=EVENT_TUPLE_TYPE)
        .key_by(lambda row: row[0])
        .process(DeduplicateByEventId(), output_type=EVENT_TUPLE_TYPE)
        .assign_timestamps_and_watermarks(watermark_strategy)
    )

    metrics_stream = (
        cleaned_stream
        .map(
            lambda row: (row[1], row[4], row[9], row[16], row[17]),
            output_type=METRIC_INPUT_TYPE,
        )
        .key_by(lambda row: row[0])
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_MINUTES)))
        .aggregate(EventMetricAggregate(), EventMetricWindow(), output_type=METRIC_OUTPUT_TYPE)
    )

    event_writer = (
        cleaned_stream
        .window_all(TumblingProcessingTimeWindows.of(Time.seconds(DELTA_BATCH_SECONDS)))
        .process(DeltaEventBatchWriter(), output_type=Types.STRING())
    )

    metric_writer = (
        metrics_stream
        .window_all(TumblingProcessingTimeWindows.of(Time.seconds(DELTA_BATCH_SECONDS)))
        .process(DeltaMetricBatchWriter(), output_type=Types.STRING())
    )

    event_writer.print()
    metric_writer.print()


def main():
    env = build_env()
    build_pipeline(env)
    env.execute("pfip_kafka_to_silver_online_flink")


if __name__ == "__main__":
    main()
