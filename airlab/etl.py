"""Pure-Python ETL building blocks (stdlib only) so they are unit-testable without Airflow.

Design principles demonstrated:
  * business logic lives OUTSIDE the DAG file (testable, cheap to import)
  * deterministic synthetic data (seeded by date) -> reproducible benchmarks
  * idempotent load (delete-write partition in one transaction)
"""
from __future__ import annotations

import csv
import random
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

CURRENCIES = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012}
FIELDS = ["order_id", "customer_id", "qty", "unit_price", "currency"]


class DataQualityError(Exception):
    pass


def generate_orders(n: int, ds: str, seed: int = 42, dirty_rate: float = 0.02) -> list[dict]:
    rng = random.Random(f"{seed}-{ds}")
    rows: list[dict] = []
    for i in range(n):
        row = {
            "order_id": f"{ds}-{i:07d}",
            "customer_id": f"C{rng.randint(1, 5000):05d}",
            "qty": rng.randint(1, 10),
            "unit_price": round(rng.uniform(1, 500), 2),
            "currency": rng.choice(list(CURRENCIES)),
        }
        if rng.random() < dirty_rate:
            defect = rng.choice(["null_price", "neg_qty", "dup_id", "bad_currency"])
            if defect == "null_price":
                row["unit_price"] = None
            elif defect == "neg_qty":
                row["qty"] = -row["qty"]
            elif defect == "dup_id" and rows:
                row["order_id"] = rows[-1]["order_id"]
            else:
                row["currency"] = "XXX"
        rows.append(row)
    return rows


def write_csv(path: Path, rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r[k]) for k in FIELDS})
    return path


def read_csv(path: Path) -> list[dict]:
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


@dataclass
class TransformResult:
    clean: list[dict] = field(default_factory=list)
    rejects: dict[str, int] = field(default_factory=dict)
    total: int = 0

    @property
    def reject_rate(self) -> float:
        return (self.total - len(self.clean)) / self.total if self.total else 0.0


def transform(rows: list[dict]) -> TransformResult:
    res, seen = TransformResult(total=len(rows)), set()

    def rej(reason):
        res.rejects[reason] = res.rejects.get(reason, 0) + 1

    for r in rows:
        price = r.get("unit_price")
        if price in ("", None):
            rej("missing_price"); continue
        try:
            qty, price = int(r["qty"]), float(price)
        except (TypeError, ValueError):
            rej("unparseable"); continue
        if qty <= 0:
            rej("non_positive_qty"); continue
        cur = r.get("currency")
        if cur not in CURRENCIES:
            rej("unknown_currency"); continue
        if r["order_id"] in seen:
            rej("duplicate_id"); continue
        seen.add(r["order_id"])
        res.clean.append({"order_id": r["order_id"], "customer_id": r["customer_id"], "qty": qty,
                          "unit_price": price, "currency": cur,
                          "amount_usd": round(qty * price * CURRENCIES[cur], 2)})
    return res


def validate(res: TransformResult, max_reject_rate: float = 0.2) -> None:
    if res.total == 0:
        raise DataQualityError("empty input")
    if res.reject_rate > max_reject_rate:
        raise DataQualityError(
            f"reject rate {res.reject_rate:.1%} > {max_reject_rate:.0%}: {res.rejects}")


def load_sqlite(db_path: Path, ds: str, rows: list[dict]) -> int:
    """Idempotent partition load: DELETE partition + INSERT in ONE transaction."""
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path), timeout=30)
    try:
        with con:
            con.execute("""CREATE TABLE IF NOT EXISTS fact_orders(
                order_date TEXT, order_id TEXT, customer_id TEXT, qty INT, unit_price REAL,
                currency TEXT, amount_usd REAL, PRIMARY KEY(order_date, order_id))""")
            con.execute("DELETE FROM fact_orders WHERE order_date=?", (ds,))
            con.executemany(
                "INSERT INTO fact_orders VALUES (?,?,?,?,?,?,?)",
                [(ds, r["order_id"], r["customer_id"], r["qty"], r["unit_price"], r["currency"],
                  r["amount_usd"]) for r in rows])
        return len(rows)
    finally:
        con.close()


def count_partition(db_path: Path, ds: str) -> tuple[int, int]:
    """(row_count, duplicate_count) for a partition."""
    con = sqlite3.connect(str(db_path))
    try:
        n, d = con.execute(
            "SELECT COUNT(*), COUNT(*)-COUNT(DISTINCT order_id) FROM fact_orders WHERE order_date=?",
            (ds,)).fetchone()
        return n, d
    finally:
        con.close()


def expected_clean_count(n: int, ds: str, seed: int, dirty: float) -> int:
    return len(transform(generate_orders(n, ds, seed, dirty)).clean)
