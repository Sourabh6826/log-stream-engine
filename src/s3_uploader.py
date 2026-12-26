import argparse
import datetime
import logging
import pathlib as pt
import time
import boto3
from botocore.exceptions import NoCredentialsError, ClientError
from boto3.exceptions import S3UploadFailedError

logging.basicConfig(level=logging.INFO)

def upload_to_s3(file_path, bucket_name, prefix="processed"):
    file_path = pt.Path(file_path)
    if not file_path.exists():
        logging.error(f"File {file_path} does not exist.")
        return False
    today = datetime.date.today()
    s3_key = f"{prefix}/year={today.year}/month={today.month:02d}/day={today.day:02d}/{file_path.name}"
    try:
        s3_client = boto3.client('s3')
        start_time = time.perf_counter()
        s3_client.upload_file(str(file_path), bucket_name, s3_key)
        elapsed = time.perf_counter() - start_time
        logging.info(f"Successfully uploaded {file_path} to s3://{bucket_name}/{s3_key} in {elapsed:.2f} seconds")
        return True
    except NoCredentialsError:
        logging.error("AWS credentials not found. Please run AWS Configure and configure your AWS credentials.")
        return False
    except ClientError as e:
        logging.error(f"Failed to upload {file_path} to S3: {e}")
        return False
    except S3UploadFailedError as e:
        logging.error(f"Failed to upload {file_path} to S3: {e}")
        return False

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Upload a file to AWS S3.")
    parser.add_argument("--file", type=pt.Path, required=True, help="Path to the file to upload.")
    parser.add_argument("--bucket", type=str, required=True, help="Name of the S3 bucket.")
    parser.add_argument("--prefix", type=str, default="processed", help="S3 prefix (folder) to upload the file to.")
    args = parser.parse_args()

    upload_to_s3(args.file, args.bucket, args.prefix)