from __future__ import annotations

import csv
from pathlib import Path

DATA_PATH = Path(__file__).resolve().parents[1] / "data" / "input" / "sales.csv"


def read_rows():
    with DATA_PATH.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def test_sample_dataset_has_expected_rows():
    rows = read_rows()
    assert len(rows) == 12


def test_order_ids_are_unique():
    rows = read_rows()
    order_ids = [row["order_id"] for row in rows]
    assert len(order_ids) == len(set(order_ids))


def test_required_numeric_values_are_valid():
    rows = read_rows()
    for row in rows:
        assert int(row["quantity"]) > 0
        assert float(row["unit_price"]) >= 0
        assert float(row["discount"]) >= 0
        assert int(row["customer_id"]) > 0
        assert int(row["product_id"]) > 0


def test_expected_total_revenue_from_sample_data():
    rows = read_rows()
    total = sum(
        int(row["quantity"]) * float(row["unit_price"]) - float(row["discount"])
        for row in rows
    )
    assert round(total, 2) == 2911.90
