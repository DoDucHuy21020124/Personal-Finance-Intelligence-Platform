from minio import Minio


BUCKET = "pfip"

MINIO_ENDPOINT = "localhost:9094"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"


client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

if __name__ == "__main__":
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
        print(f"Bucket '{BUCKET}' created.")
    else:
        print(f"Bucket '{BUCKET}' already exists.")