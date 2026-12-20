import logging
import random
import datetime
import pathlib as pt
import time
import argparse

logging.basicConfig(level=logging.INFO)

def generate_logs(output_path, total_rows, batch_size=50_000):
    start_time = time.perf_counter()
    output_path = pt.Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8",newline="") as f:
        f.write("tx_id,user_id,timestamp,amount,status\n")
        batch=[]
        for i in range(total_rows):
            if (i+1) % 1_000_000 == 0:
                logging.info(f"Generated {i+1:,} rows...")
            if i>0 and random.random() < 0.01:
                tx_id=f"tx_{i}"
            else:
                tx_id=f"tx_{i+1}"
            user_id=f"{random.randint(1,500_000)}"
            timestamp=datetime.datetime.now().isoformat()
            amount=round(random.uniform(10.0, 50000.0), 2)
            status=random.choice(["SUCCESS","SUCCESS","SUCCESS","FAILED", "PENDING"])
            batch.append(f"{tx_id},{user_id},{timestamp},{amount},{status}\n")
            if len(batch) >= batch_size:
                f.writelines(batch)
                batch.clear()
        if batch:
            f.writelines(batch)
    logging.info("Done!")
    elapsed = time.perf_counter() - start_time
    size_mb = output_path.stat().st_size / (1024 * 1024)
    logging.info(f"Elapsed time: {elapsed:.2f} seconds")
    logging.info(f"File size: {size_mb:.2f} MB")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate synthetic transaction logs.")
    parser.add_argument("--out", type=pt.Path,default=pt.Path("data/raw/transactions_10m.csv"),
                        help="Path to output CSV file.")
    parser.add_argument("--rows", type=int,default=10_000_000, help="Total number of rows to generate.")
    args = parser.parse_args()

    generate_logs(args.out, args.rows)