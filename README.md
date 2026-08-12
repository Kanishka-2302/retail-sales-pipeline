**Retail Sales ETL Pipeline**

An end-to-end ETL pipeline built with PySpark that extracts raw retail sales data, cleans and transforms it, computes business KPIs, and loads the curated dataset into PostgreSQL for reporting and visualization in Grafana.

**What it does**

**Extract** - reads raw retail sales data from CSV into a Spark DataFrame.

**Clean** - drops unusable rows (missing order IDs, missing quantities), removes a confirmed sentinel/placeholder value (quantity == 999), and standardizes inconsistent categorical and date fields.

**Transform** - derives business metrics (revenue, profit_margin), buckets orders into segments (age_group, value_tier), and extracts date parts (order_month, order_year) for time-based reporting.

**Aggregate** - computes KPIs: total revenue, revenue by region/category, top and least-selling products, monthly revenue trend, return rate, and unique customers by region.

**Load** - writes the cleaned and curated datasets to disk as Parquet, and loads the curated dataset into PostgreSQL via JDBC.

**Visualize** - a Grafana dashboard connects to PostgreSQL to display the KPIs above, with interactive region/category filtering.

retail-sales-pipeline/

├── src/

│   ├── config.py       # env vars, paths, JDBC settings, cleaning thresholds

│   ├── extract.py      # Spark session + raw CSV extraction

│   ├── clean.py        # row/column-level data cleaning

│   ├── transform.py    # derived columns, bucketing, date extraction

│   ├── aggregate.py    # KPI computations

│   ├── load.py         # write to Postgres via JDBC

│   └── main.py         # orchestrates the full pipeline end to end

├── data/

│   ├── raw/             # input CSV (gitignored)

│   ├── cleaned/          # output of clean.py, as Parquet (gitignored)

│   └── curated/          # output of transform.py, as Parquet (gitignored)

├── scratch_clean.py     # exploratory verification of clean.py (not part of pipeline)

├── scratch_transform.py # exploratory verification of transform.py

├── scratch_aggregate.py # exploratory verification of aggregate.py

├── .env                 # DB credentials (gitignored, not committed)

├── .gitignore

└── requirements.txt

**Key data quality decisions**

1. quantity == 999: identified as a placeholder value, not a real order quantity. Evidence- the exact value repeated across completely unrelated products and categories (books, clothing, groceries), with no plausible real-world explanation. Dropped.
2. unit_price outliers: investigated rather than assumed corrupt. Drilling into the specific products behind high unit_price values showed they were consistently laptops, smartphones, tablets, and headphones, plausible premium electronics with normal profit margins. Left untouched.

**Dashboard**

A Grafana dashboard connects to the curated_sales PostgreSQL table, visualizing:

1. Revenue by region and product category

2. Monthly revenue trend

3. Top and least-selling products

4. Return rate

The dashboard supports filtering of each KPI by month via a dropdown variable.


<img width="1470" height="838" alt="Screenshot 2026-08-12 at 3 59 29 PM" src="https://github.com/user-attachments/assets/21b00636-40fc-406b-a94d-f0f9b33cb0b1" />

**Tech stack**

PySpark · PostgreSQL · Grafana · Python
