"""E03 unit test cases (no Airflow needed).
TC-10 determinism  TC-11 transform rules  TC-12 gate trips  TC-13 idempotent load
TC-14 load replaces partition only
"""
import pytest
from airlab import etl


def test_tc10_deterministic():
    assert etl.generate_orders(200, "2025-01-01") == etl.generate_orders(200, "2025-01-01")
    assert etl.generate_orders(200, "2025-01-01") != etl.generate_orders(200, "2025-01-02")


def test_tc11_transform_rules():
    rows = [
        {"order_id": "1", "customer_id": "c", "qty": "2", "unit_price": "10", "currency": "EUR"},
        {"order_id": "2", "customer_id": "c", "qty": "2", "unit_price": "", "currency": "USD"},
        {"order_id": "3", "customer_id": "c", "qty": "-1", "unit_price": "5", "currency": "USD"},
        {"order_id": "1", "customer_id": "c", "qty": "1", "unit_price": "5", "currency": "USD"},
        {"order_id": "4", "customer_id": "c", "qty": "1", "unit_price": "5", "currency": "XXX"},
    ]
    r = etl.transform(rows)
    assert len(r.clean) == 1 and r.clean[0]["amount_usd"] == 21.6
    assert r.rejects == {"missing_price": 1, "non_positive_qty": 1, "duplicate_id": 1, "unknown_currency": 1}


def test_tc12_gate_trips_on_dirty_data():
    r = etl.transform(etl.generate_orders(1000, "2025-01-01", dirty_rate=0.5))
    with pytest.raises(etl.DataQualityError):
        etl.validate(r, 0.2)
    etl.validate(etl.transform(etl.generate_orders(1000, "2025-01-01", dirty_rate=0.02)), 0.2)


def test_tc13_idempotent_load(tmp_path):
    db = tmp_path / "w.db"
    rows = etl.transform(etl.generate_orders(500, "2025-01-01")).clean
    for _ in range(3):
        etl.load_sqlite(db, "2025-01-01", rows)
    assert etl.count_partition(db, "2025-01-01") == (len(rows), 0)


def test_tc14_other_partitions_untouched(tmp_path):
    db = tmp_path / "w.db"
    a = etl.transform(etl.generate_orders(100, "2025-01-01")).clean
    b = etl.transform(etl.generate_orders(100, "2025-01-02")).clean
    etl.load_sqlite(db, "2025-01-01", a); etl.load_sqlite(db, "2025-01-02", b)
    etl.load_sqlite(db, "2025-01-01", a[:10])
    assert etl.count_partition(db, "2025-01-01")[0] == 10
    assert etl.count_partition(db, "2025-01-02")[0] == len(b)
