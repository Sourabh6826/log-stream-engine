![Python CI](https://github.com/Sourabh6826/log-stream-engine/actions/workflows/ci.yml/badge.svg)

# Log Stream Engine

A memory-safe Python data engineering pipeline that generates 10 million synthetic transaction logs, streams them into Snappy-compressed Parquet in constant $O(1)$ RAM, tracks Top-K transactions with a Min-Heap, and lands them in a Hive-partitioned AWS S3 Data Lake.

## Architecture

`generate_logs.py` (CSV Generator) → `stream_processor.py` (Generator + Min-Heap + Chunked PyArrow Parquet) → `s3_uploader.py` (Boto3 Hive-Partitioned S3 Upload)

## 10-Million-Row Benchmark

| Metric | Result |
| :--- | :--- |
| **Total Rows Processed** | 10,000,000 |
| **Raw CSV Size** | 583.13 MB |
| **Snappy Parquet Size** | 246.86 MB (58% reduction) |
| **Peak Python RAM (`tracemalloc`)** | **25.12 MB** (constant $O(1)$) |
| **CSV Generation Time** | 40.56 s |
| **Stream Processing Time** | 128.48 s |
| **AWS S3 Upload Time (`ap-south-1`)** | 35.87 s |

## Quickstart

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Generate synthetic transaction logs
python src/generate_logs.py --rows 10000000

# 3. Stream-process into Parquet & compute Top-10 SUCCESS transactions
python src/stream_processor.py

# 4. Upload to Hive-partitioned S3 Data Lake (requires `aws configure`)
python src/s3_uploader.py --file data/processed/transactions_10m.parquet --bucket <your-bucket-name>

# 5. Run unit tests
python -m pytest -v

## Testing & CI
```

Automated unit tests (`pytest`) run on every push and pull request via **GitHub Actions** (`.github/workflows/ci.yml`):

* **Data Quality & Schema Resilience:** Verifies `read_logs_stream` skips malformed rows (missing columns or invalid numeric types) without crashing and casts `user_id` (`int`) and `amount` (`float`) accurately.
* **Batch Flushing & Edge Cases:** Uses `pytest`'s `tmp_path` fixture to test `process_stream` with a small `batch_size` (e.g., 5 rows with `batch_size=2`), confirming both full batches and leftover tail rows are flushed cleanly to Parquet.
