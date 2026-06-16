# PySpark Sales Aggregation Pipeline

This project processes CSV sales data using PySpark DataFrames, performs transformations, aggregates sales metrics, and saves analytics tables as both Parquet and CSV.

## Project structure

```text
pyspark_sales_aggregation_pipeline/
├── src/
│   ├── __init__.py
│   └── sales_aggregation.py
├── data/
│   └── input/
│       └── sales.csv
├── output/
├── tests/
│   ├── test_static_dataset.py
│   └── test_pyspark_pipeline.py
├── docs/
│   └── data_flow.md
├── requirements.txt
├── pyproject.toml
└── run_pipeline.sh
```

## Architecture

```text
CSV sales data
      │
      ▼
PySpark DataFrame pipeline
      ├── setup Spark session
      ├── load CSV with explicit schema
      ├── clean invalid records
      ├── calculate gross and net sales
      └── derive date fields
      │
      ▼
Aggregated output tables
      ├── daily_sales
      ├── sales_by_category
      ├── sales_by_region
      ├── customer_summary
      └── product_summary
      │
      ▼
Saved as Parquet and CSV
```

## Step 1: Setup Spark session

The Spark session is created in `src/sales_aggregation.py`:

```python
SparkSession.builder.appName("PySparkSalesAggregationPipeline") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()
```

## Step 2: Load CSV dataset

Input file:

```text
data/input/sales.csv
```

The pipeline uses an explicit schema instead of relying on inferred types.

## Step 3: Perform transformations

The transformation step:

- Drops records missing critical IDs and dates
- Rejects invalid quantities, prices, discounts, and negative net sales
- Calculates `gross_amount = quantity * unit_price`
- Calculates `net_sales = gross_amount - discount`
- Derives `order_day`, `order_month`, and `order_year`

## Step 4: Aggregate sales metrics

The pipeline creates:

| Output table | Purpose |
|---|---|
| `clean_sales` | Clean transaction-level data |
| `daily_sales` | Daily orders, customers, units, revenue, AOV |
| `sales_by_category` | Revenue and units by product category |
| `sales_by_region` | Revenue and customers by region |
| `customer_summary` | Customer lifetime value and average order value |
| `product_summary` | Product-level sales performance |

## Step 5: Save output tables

Outputs are saved to:

```text
output/parquet/<table_name>/
output/csv/<table_name>/
```

## Run locally

Install Java 8, 11, or 17 first. Then run:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
python -m src.sales_aggregation --input data/input/sales.csv --output output
```

On Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
python -m src.sales_aggregation --input data/input/sales.csv --output output
```

## One-command run

```bash
chmod +x run_pipeline.sh
./run_pipeline.sh
```

## Run tests

```bash
python -m pytest -q
```

The static tests can run without PySpark. The Spark pipeline test is skipped automatically if PySpark is not installed.

## Expected sample metrics

From the included sample dataset:

```text
Raw rows: 12
Clean rows: 12
Total net revenue: 2911.90
Output tables: 6
```

Expected category revenue:

```text
Electronics: 2070.43
Furniture: 798.97
Office Supplies: 42.50
```
