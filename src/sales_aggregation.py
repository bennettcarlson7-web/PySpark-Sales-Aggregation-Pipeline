"""PySpark Sales Aggregation Pipeline.

This project demonstrates a small production-style Spark DataFrame pipeline:
1. Create a Spark session.
2. Load raw CSV sales data.
3. Clean and enrich records.
4. Aggregate business metrics.
5. Save output tables as Parquet and CSV.
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Dict

try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DateType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )
except ImportError as exc:  # pragma: no cover - handled by runtime message
    raise SystemExit(
        "PySpark is not installed. Run: pip install -r requirements.txt"
    ) from exc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
LOGGER = logging.getLogger("pyspark_sales_aggregation")

SALES_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), False),
        StructField("order_date", DateType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("customer_name", StringType(), False),
        StructField("region", StringType(), False),
        StructField("product_id", IntegerType(), False),
        StructField("product_name", StringType(), False),
        StructField("category", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price", DoubleType(), False),
        StructField("discount", DoubleType(), False),
    ]
)

REQUIRED_COLUMNS = [field.name for field in SALES_SCHEMA.fields]


def create_spark_session(app_name: str = "PySparkSalesAggregationPipeline") -> SparkSession:
    """Create a local Spark session for batch processing."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def load_sales_csv(spark: SparkSession, input_path: str) -> DataFrame:
    """Load sales CSV using an explicit schema."""
    LOGGER.info("Loading sales data from %s", input_path)
    df = spark.read.option("header", True).schema(SALES_SCHEMA).csv(input_path)
    return df


def validate_columns(df: DataFrame) -> None:
    """Validate expected CSV schema columns are present."""
    missing = sorted(set(REQUIRED_COLUMNS) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def transform_sales(df: DataFrame) -> DataFrame:
    """Clean, validate, and enrich sales records."""
    validate_columns(df)

    cleaned = (
        df.dropna(subset=["order_id", "order_date", "customer_id", "product_id"])
        .filter(F.col("quantity") > 0)
        .filter(F.col("unit_price") >= 0)
        .filter(F.col("discount") >= 0)
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("net_sales", F.round(F.col("gross_amount") - F.col("discount"), 2))
        .filter(F.col("net_sales") >= 0)
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        .withColumn("order_day", F.to_date("order_date"))
    )

    return cleaned


def aggregate_sales(df: DataFrame) -> Dict[str, DataFrame]:
    """Create analytics tables from cleaned sales data."""
    daily_sales = (
        df.groupBy("order_day")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("net_sales"), 2).alias("revenue"),
            F.round(F.avg("net_sales"), 2).alias("avg_order_value"),
        )
        .orderBy("order_day")
    )

    sales_by_category = (
        df.groupBy("category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("net_sales"), 2).alias("revenue"),
        )
        .orderBy(F.desc("revenue"))
    )

    sales_by_region = (
        df.groupBy("region")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
            F.round(F.sum("net_sales"), 2).alias("revenue"),
        )
        .orderBy(F.desc("revenue"))
    )

    customer_summary = (
        df.groupBy("customer_id", "customer_name", "region")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units_purchased"),
            F.round(F.sum("net_sales"), 2).alias("customer_lifetime_value"),
            F.round(F.avg("net_sales"), 2).alias("avg_order_value"),
        )
        .orderBy(F.desc("customer_lifetime_value"))
    )

    product_summary = (
        df.groupBy("product_id", "product_name", "category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("net_sales"), 2).alias("revenue"),
        )
        .orderBy(F.desc("revenue"))
    )

    return {
        "clean_sales": df,
        "daily_sales": daily_sales,
        "sales_by_category": sales_by_category,
        "sales_by_region": sales_by_region,
        "customer_summary": customer_summary,
        "product_summary": product_summary,
    }


def save_table(df: DataFrame, output_root: Path, table_name: str) -> None:
    """Save one table as both Parquet and CSV."""
    parquet_path = output_root / "parquet" / table_name
    csv_path = output_root / "csv" / table_name

    LOGGER.info("Writing %s to %s and %s", table_name, parquet_path, csv_path)
    df.coalesce(1).write.mode("overwrite").parquet(str(parquet_path))
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(csv_path))


def save_outputs(tables: Dict[str, DataFrame], output_path: str) -> None:
    """Save all generated tables."""
    output_root = Path(output_path)
    output_root.mkdir(parents=True, exist_ok=True)
    for table_name, table_df in tables.items():
        save_table(table_df, output_root, table_name)


def run_pipeline(input_path: str, output_path: str, show_preview: bool = True) -> Dict[str, int]:
    """Run the full PySpark sales aggregation pipeline."""
    spark = create_spark_session()
    try:
        raw = load_sales_csv(spark, input_path)
        cleaned = transform_sales(raw)
        tables = aggregate_sales(cleaned)
        save_outputs(tables, output_path)

        metrics = {
            "raw_rows": raw.count(),
            "clean_rows": cleaned.count(),
            "output_tables": len(tables),
        }

        LOGGER.info("Pipeline metrics: %s", metrics)
        if show_preview:
            LOGGER.info("Daily sales preview")
            tables["daily_sales"].show(truncate=False)
            LOGGER.info("Sales by category preview")
            tables["sales_by_category"].show(truncate=False)

        return metrics
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run PySpark sales aggregation pipeline")
    parser.add_argument("--input", default="data/input/sales.csv", help="Input CSV file path")
    parser.add_argument("--output", default="output", help="Output directory")
    parser.add_argument("--no-preview", action="store_true", help="Disable console previews")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_pipeline(args.input, args.output, show_preview=not args.no_preview)


if __name__ == "__main__":
    main()
