import os
import boto3
from pathlib import Path

BUCKET_NAME = "floyd-olist-ecommerce-dw"  # update if you used a different name
REGION = "ap-south-1"


def upload_directory(local_dir: str, s3_prefix: str, allowed_ext: tuple[str, ...]):
    s3 = boto3.client("s3", region_name=REGION)
    base_path = Path(local_dir)
    uploaded = 0

    for file_path in base_path.rglob("*"):
        if not file_path.is_file():
            continue
        if file_path.name.startswith(".") or file_path.name == "_SUCCESS":
            continue
        if not file_path.name.endswith(allowed_ext):
            continue

        rel_path = file_path.relative_to(base_path).as_posix()
        s3_key = f"{s3_prefix}/{rel_path}"
        s3.upload_file(str(file_path), BUCKET_NAME, s3_key)
        uploaded += 1
        print(f"[S3] Uploaded -> s3://{BUCKET_NAME}/{s3_key}")

    print(f"Done: {uploaded} files uploaded to {s3_prefix}/\n")


if __name__ == "__main__":
    upload_directory("data/raw", "raw", (".csv",))
    upload_directory("data/curated", "curated", (".parquet",))
