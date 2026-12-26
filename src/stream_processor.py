import logging
import pathlib as pt
import argparse
import heapq
import time
import tracemalloc
import pyarrow as pa
import pyarrow.parquet as pq

logging.basicConfig(level=logging.INFO)
SCHEMA = pa.schema([
    pa.field("tx_id", pa.string()),
    pa.field("user_id", pa.int32()),
    pa.field("timestamp", pa.string()),
    pa.field("amount", pa.float64()),
    pa.field("status", pa.string())
])

def read_logs_stream(file_path):
    file_path=pt.Path(file_path)
    if not file_path.exists():
        logging.error(f"file {file_path} does not exist.")
        return
    with open(file_path,"r", encoding="utf-8") as f:
        next(f,None) #Skip header
        for line_num,line in enumerate(f, start=2):
            parts=line.strip().split(",")
            if len(parts) != 5:
                logging.warning(f"Line {line_num} is malformed: {line.strip()}")
                continue
            try:
                tx_id, user_id, timestamp, amount, status = parts
                yield (
                    tx_id,
                    int(user_id),
                    timestamp,
                    float(amount),
                    status
                )
            except ValueError as e:
                logging.warning(f"Line {line_num} has invalid data types: {line.strip()} - Error: {e}")
                continue

def process_stream(input_path,output_path, batch_size=100_000, top_k=10):
    tracemalloc.start()
    start_time = time.perf_counter()
    buff_tx=[]
    buff_user=[]
    buff_timestamp=[]
    buff_amount=[]
    buff_status=[]
    output_path=pt.Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    top_k_heap=[]
    total_processed = 0
    with pq.ParquetWriter(output_path, SCHEMA,compression="snappy") as writer:
        for tx_id, user_id, timestamp, amount, status in read_logs_stream(input_path):
            buff_tx.append(tx_id)
            buff_user.append(user_id)
            buff_timestamp.append(timestamp)
            buff_amount.append(amount)
            buff_status.append(status)
            if len(buff_tx) >= batch_size:
                table=pa.Table.from_arrays(
                    [buff_tx,buff_user,buff_timestamp,buff_amount,buff_status],
                    schema=SCHEMA
                )
                writer.write_table(table)
                buff_tx.clear()
                buff_user.clear()
                buff_timestamp.clear()
                buff_amount.clear()
                buff_status.clear()



            total_processed += 1
            if status == "SUCCESS":
                item=(amount,tx_id,user_id)
                if len(top_k_heap) < top_k:
                    heapq.heappush(top_k_heap, item)
                elif (amount > top_k_heap[0][0]):
                    heapq.heapreplace(top_k_heap, item)

        if buff_tx:
            table=pa.Table.from_arrays(
                [buff_tx,buff_user,buff_timestamp,buff_amount,buff_status],
                schema=SCHEMA
            )
            writer.write_table(table)
            buff_tx.clear()
            buff_user.clear()
            buff_timestamp.clear()
            buff_amount.clear()
            buff_status.clear()
    current_mem, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    elapsed = time.perf_counter() - start_time
    logging.info(f"Elapsed time: {elapsed:.2f} seconds")
    logging.info(f"output paraquet size: {output_path.stat().st_size / (1024 * 1024):.2f} MB")
    logging.info(f"Current memory usage: {current_mem / (1024 * 1024):.2f} MB")
    logging.info(f"Peak memory usage: {peak_mem / (1024 * 1024):.2f} MB")
    sorted_top_k=sorted(top_k_heap, reverse=True)
    for rank, item in enumerate(sorted_top_k, start=1):
        amount, tx_id, user_id = item
        logging.info(f"Rank {rank}: tx_id={tx_id}, user_id={user_id}, amount={amount}")
    logging.info(f"Total rows processed: {total_processed}")    


if __name__=="__main__":
    parser=argparse.ArgumentParser(description="Process transaction logs in a streaming fashion.")
    parser.add_argument("--in-file", type=pt.Path,default=pt.Path("data/raw/transactions_10m.csv"), help="Path to input CSV file.")
    parser.add_argument("--out-file", type=pt.Path, default=pt.Path("data/processed/transactions_10m.parquet"), help="Path to output Parquet file.")
    parser.add_argument("--batch_size", type=int, default=100_000, help="Number of rows to process in each batch.")
    parser.add_argument("--top_k", type=int, default=10, help="Number of top transactions to keep based on amount.")
    args=parser.parse_args()

    process_stream(args.in_file,args.out_file,args.batch_size,args.top_k)