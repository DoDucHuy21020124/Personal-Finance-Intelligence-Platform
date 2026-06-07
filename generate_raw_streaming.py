import json
from datetime import datetime
from pathlib import Path

import pandas as pd
from deltalake.writer import write_deltalake


BASE_DIR = Path(__file__).resolve().parent
STREAMING_PATH = BASE_DIR / "output" / "streaming" / "events.json"

BUCKET = "pfip"
MINIO_ENDPOINT = "localhost:9094"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BRONZE_STREAM_DIR = "bronze/streaming_events"


def read_streaming_events(path):
    rows = []
    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            payload = line.strip()
            if payload:
                rows.append(json.loads(payload))
    return pd.DataFrame(rows)


def add_ingest_metadata(df, source_file):
    enriched = df.copy().reset_index(drop=True)
    batch_id = f"streaming_events_{datetime.utcnow().strftime('%Y%m%dT%H%M%S%fZ')}"
    enriched["ingest_ts"] = datetime.utcnow()
    enriched["batch_id"] = batch_id
    enriched["source_offset"] = range(len(enriched))
    enriched["source_file"] = source_file
    return enriched


def main():
    events_df = read_streaming_events(STREAMING_PATH)
    events_df = add_ingest_metadata(events_df, source_file=STREAMING_PATH.name)

    write_deltalake(
        f"s3://{BUCKET}/{BRONZE_STREAM_DIR}",
        events_df,
        mode="overwrite",
        storage_options={
            "endpoint_url": f"http://{MINIO_ENDPOINT}",
            "access_key_id": MINIO_ACCESS_KEY,
            "secret_access_key": MINIO_SECRET_KEY,
            "allow_http": "true",
        },
    )
    print(f"Uploaded {len(events_df):,} streaming events to s3://{BUCKET}/{BRONZE_STREAM_DIR}")


if __name__ == "__main__":
    main()
