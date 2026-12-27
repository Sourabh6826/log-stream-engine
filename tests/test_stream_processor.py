import pyarrow.parquet as pq
from src.stream_processor import read_logs_stream, process_stream
def test_read_logs_stream_skips_malformed_rows(tmp_path):
    csv_file= tmp_path / "sample.csv"
    csv_file.write_text("tx_id,user_id,timestamp,amount,status\ntx_1,101,2026-12-26T10:00:00,250.50,SUCCESS\ntx_2,102,2026-12-26T10:01:00,100.00,FAILED\ntx_3,103,2026-12-26T10:02:00\ntx_4,104,2026-12-26T10:03:00,not_a_number,SUCCESS\n")   
    rows = list(read_logs_stream(csv_file))
    assert len(rows) == 2
    assert isinstance(rows[0][1], int)
    assert isinstance(rows[0][3], float)

def test_process_stream_writes_parquet_and_handles_leftover_rows(tmp_path):
    csv_file = tmp_path / "five_rows.csv"
    csv_file.write_text("tx_id,user_id,timestamp,amount,status\ntx_1,101,2026-12-26T10:00:00,250.50,SUCCESS\ntx_2,102,2026-12-26T10:01:00,100.00,FAILED\ntx_3,103,2026-12-26T10:02:00,150.00,SUCCESS\ntx_4,104,2026-12-26T10:03:00,400.00,SUCCESS\ntx_5,105,2026-12-26T10:04:00,11.00,FAILED\n")
    out_parquet = tmp_path / "output.parquet"
    process_stream(csv_file, out_parquet,batch_size=2, top_k=2)
    assert out_parquet.exists()
    table = pq.read_table(out_parquet)
    assert table.num_rows == 5
