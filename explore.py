"""Look at a raw file before trusting the pipeline's assumptions."""
import sys
from pathlib import Path

import duckdb

from pipeline import fetch_bronze

month = sys.argv[1] if len(sys.argv) > 1 else "2024-02"
trips = fetch_bronze(month, Path("data"))[0].as_posix()
con = duckdb.connect()
con.execute(f"CREATE VIEW t AS SELECT * FROM read_parquet('{trips}')")
for title, sql in {
    "Column summary": "SUMMARIZE t",
    "Sign of total_amount by payment_type":
        "SELECT payment_type, sign(total_amount) AS s, count(*) FROM t GROUP BY ALL ORDER BY ALL",
    "Negative rows with a positive mirror (same vendor, times, zones, amount)": """
        SELECT count(*) AS negatives,
               count(*) FILTER (WHERE EXISTS (SELECT 1 FROM t p WHERE p.total_amount = -n.total_amount
                 AND p.VendorID = n.VendorID AND p.PULocationID = n.PULocationID
                 AND p.DOLocationID = n.DOLocationID
                 AND p.tpep_pickup_datetime = n.tpep_pickup_datetime
                 AND p.tpep_dropoff_datetime = n.tpep_dropoff_datetime)) AS mirrored
        FROM t n WHERE n.total_amount < 0""",
    "Pickup date range": "SELECT min(tpep_pickup_datetime), max(tpep_pickup_datetime) FROM t",
}.items():
    print(f"\n== {title}")
    con.sql(sql).show(max_rows=40, max_width=200)
