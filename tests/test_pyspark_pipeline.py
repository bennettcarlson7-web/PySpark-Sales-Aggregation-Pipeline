from __future__ import annotations

from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark", reason="PySpark is not installed in this environment")

from src.sales_aggregation import (  # noqa: E402
    aggregate_sales,
    create_spark_session,
    load_sales_csv,
    transform_sales,
)

DATA_PATH = Path(__file__).resolve().parents[1] / "data" / "input" / "sales.csv"


def test_pipeline_aggregates_expected_category_revenue():
    spark = create_spark_session("pytest-sales-aggregation")
    try:
        raw = load_sales_csv(spark, str(DATA_PATH))
        cleaned = transform_sales(raw)
        tables = aggregate_sales(cleaned)
        category_rows = {
            row["category"]: row["revenue"]
            for row in tables["sales_by_category"].collect()
        }
        assert category_rows["Electronics"] == 2070.43
        assert category_rows["Furniture"] == 798.97
        assert category_rows["Office Supplies"] == 42.5
    finally:
        spark.stop()
