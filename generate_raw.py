import io
import argparse
import pandas as pd
from minio import Minio
from deltalake.writer import write_deltalake
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as fs
from tqdm import tqdm

import os
from datetime import datetime

BUCKET = "pfip"

MINIO_ENDPOINT = "localhost:9094"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

OUTPUT_DIR = "output"
OFFLINE_DIR = f"{OUTPUT_DIR}/offline"
BRONZE_DIR = "bronze"

client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

# s3 = fs.S3FileSystem(
#     access_key=MINIO_ACCESS_KEY,
#     secret_key=MINIO_SECRET_KEY,
#     endpoint_override=MINIO_ENDPOINT,
#     scheme="http"
# )

def add_ingest_metadata(df: pd.DataFrame, batch_id: str, source_file: str):
    enriched = df.copy().reset_index(drop=True)
    enriched["ingest_ts"] = datetime.utcnow()
    enriched["batch_id"] = batch_id
    enriched["source_offset"] = range(len(enriched))
    enriched["source_file"] = source_file
    return enriched


def upload_parquet(df: pd.DataFrame, path: str):
    """Upload a single Parquet file to MinIO."""
    path = str(path)
    data = df.to_parquet(index=False)
    client.put_object(BUCKET, path, io.BytesIO(data), len(data))
    print(f"  Uploaded  s3://{BUCKET}/{path}  ({len(df)} rows)")


def upload_delta(df: pd.DataFrame, path: str):
    """Write a Delta table directly to MinIO using S3-compatible storage options.

    deltalake writes a folder structure:
        <topic>/
            part-0.parquet      ← actual data
            _delta_log/
                00000.json      ← transaction log (what makes it Delta)
    """
    path = str(path)

    write_deltalake(
        f"s3://{BUCKET}/{path}",
        df,
        mode="append",
        storage_options={
            "endpoint_url": f"http://{MINIO_ENDPOINT}",
            "access_key_id": MINIO_ACCESS_KEY,
            "secret_access_key": MINIO_SECRET_KEY,
            "allow_http": "true",
        },
    )
    print(f"  Uploaded  s3://{BUCKET}/{path}  ({len(df)} rows)")


def upload(df: pd.DataFrame, path: str, format: str='parquet'):
    if format == "parquet":
        upload_parquet(df, path)
    elif format == "delta":
        upload_delta(df, path)
    else:
        raise ValueError(f"Unsupported format: {format}")

def read_parquet(path: str):
    dataset = ds.dataset(
        path,
        format="parquet",
        partitioning="hive"
    )
    return dataset.to_table().to_pandas()

if __name__ == '__main__':
    offline_data = os.listdir(OFFLINE_DIR)

    for filename in tqdm(offline_data, total=len(offline_data), desc="Uploading offline data"):
        filepath = os.path.join(OFFLINE_DIR, filename)
        # if os.path.isdir(filepath):
        #     filename = filename + '.parquet'
        filename = os.path.splitext(filename)[0]
        df = read_parquet(filepath)
        batch_id = f"{filename}_{datetime.utcnow().strftime('%Y%m%dT%H%M%S%fZ')}"
        df = add_ingest_metadata(df, batch_id=batch_id, source_file=filename)
        upload(df, f"{BRONZE_DIR}/{filename}", format="delta")
        print(f"Uploaded {filename} to MinIO in {BUCKET}/{BRONZE_DIR}")
        
            