# PySpark Sales Aggregation Data Flow

```text
CSV sales file
    ↓
Spark DataFrame load with explicit schema
    ↓
Cleaning and enrichment
    ├── remove missing critical IDs/dates
    ├── reject invalid quantity, price, and discount values
    ├── calculate gross_amount
    ├── calculate net_sales
    └── derive day/month/year fields
    ↓
Aggregations
    ├── daily_sales
    ├── sales_by_category
    ├── sales_by_region
    ├── customer_summary
    └── product_summary
    ↓
Output tables
    ├── Parquet
    └── CSV
```
