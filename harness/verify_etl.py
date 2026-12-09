"""E03 verification: partition row count == expected clean count, no duplicates."""
import argparse, os, sys
from pathlib import Path

from airlab import etl
from airlab.bench import write_result

ap = argparse.ArgumentParser()
ap.add_argument("--ds", default="2025-01-01")
ap.add_argument("--rows", type=int, required=True)
ap.add_argument("--dirty", type=float, required=True)
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--case", required=True)
ap.add_argument("--expect-empty", action="store_true", help="gate must have blocked the load")
a = ap.parse_args()

db = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data")) / "warehouse.db"
if a.expect_empty:
    n, dups = (etl.count_partition(db, a.ds) if db.exists() else (0, 0))
    exp = 0
    ok = n == 0
else:
    exp = etl.expected_clean_count(a.rows, a.ds, a.seed, a.dirty)
    n, dups = etl.count_partition(db, a.ds)
    ok = (n == exp) and dups == 0
write_result("e03_verify", a.case, "ok" if ok else "fail",
             {"expected_rows": exp, "actual_rows": n, "duplicates": dups}, vars(a))
print(f"expected={exp} actual={n} dups={dups}")
sys.exit(0 if ok else 1)
