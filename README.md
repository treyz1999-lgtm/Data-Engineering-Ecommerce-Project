# E-Commerce Data Engineering Pipeline (Databricks + PySpark)

## Overview

This project simulates a real-world **data engineering pipeline** for a fictional global e-commerce platform using **Databricks**, **PySpark**, and **Delta Lake**.

The objective was to build an end-to-end ETL pipeline that ingests raw transactional and dimensional data from managed Databricks volume storage, processes it through a **medallion architecture (Bronze → Silver → Gold)**, and produces analytics-ready datasets for reporting and business intelligence.

This project was created to strengthen my understanding of modern data engineering workflows, including distributed processing, data modeling, orchestration, and Spark optimization.

---

## Business Problem

A global e-commerce company collects data from multiple operational systems, including:

* Customer records
* Product catalog
* Brand and category mappings
* Order transactions
* Calendar/date data

Raw source data is often inconsistent and not ready for analytics due to:

* Missing values
* Mixed data formats
* Duplicate or dirty records
* Inconsistent naming conventions
* Multiple currencies and regions

The goal is to transform this raw data into clean, reliable tables that analysts and BI tools can use for:

* Revenue reporting
* Customer analysis
* Regional performance tracking
* Product performance insights
* Operational dashboards

---

## Tech Stack

* Databricks
* PySpark
* Spark SQL
* Delta Lake
* GitHub
* Medallion Architecture

---

## Architecture

### High-Level Pipeline

```text
Raw CSV Files
    ↓
Databricks Volume Storage
    ↓
Bronze Layer (Raw Delta Tables)
    ↓
Silver Layer (Cleaned & Standardized)
    ↓
Gold Layer (Business-Ready Tables)
    ↓
BI / Analytics / Dashboards
```

---

## Data Sources

The pipeline ingests raw CSV files representing source system exports.

### Dimension Data

* Brands
* Categories
* Products
* Customers
* Calendar

### Fact Data

* Order Items (3 months of transaction data)

---

# Medallion Architecture

## Bronze Layer

The Bronze layer stores raw ingested data in **Delta format** with minimal transformation.

### Purpose

* Preserve raw source data
* Add ingestion metadata
* Enable schema enforcement
* Create reproducible data lineage

Metadata added during ingestion:

* Source file path
* Ingestion timestamp

Example Bronze Tables:

```sql
ecommerce.bronze.brz_brands
ecommerce.bronze.brz_products
ecommerce.bronze.brz_customers
ecommerce.bronze.brz_order_items
```

Example ingestion:

```python
df.write.format("delta") \
  .mode("overwrite") \
  .option("mergeSchema", "true") \
  .saveAsTable("ecommerce.bronze.brz_brands")
```

---

## Silver Layer

The Silver layer performs data cleaning and normalization.

### Transformations Performed

* Trim whitespace
* Remove invalid special characters
* Standardize categorical values
* Cast columns to correct data types
* Handle missing/null values
* Normalize inconsistent quantity formats
* Clean product and customer data

Example cleaning:

Before:

```text
" Nike "
"N!ke"
```

After:

```text
Nike
Nike
```

Example transformation:

```python
F.regexp_replace(F.col("brand_code"), r'[^A-Za-z0-9]', '')
```

This layer creates reliable, standardized datasets for downstream processing.

---

## Gold Layer

The Gold layer contains business-ready tables optimized for analytics and OLAP workloads.

### Gold Transformations

Examples:

* Customer region mapping
* Date dimension enrichment
* Currency normalization
* Aggregated metrics
* Fact/dimension modeling

Additional analytics columns created:

* `date_id`
* `month_name`
* `is_weekend`
* Region classification
* Revenue in normalized currency

Example Gold Tables:

```sql
ecommerce.gold.gld_dim_customers
ecommerce.gold.gld_dim_calendar
ecommerce.gold.gld_fact_orders
```

These tables are optimized for:

* Dashboards
* KPI reporting
* Revenue analysis
* Customer segmentation

---

# Fact vs Dimension Modeling

This project uses dimensional modeling.

## Fact Tables

Contain measurable business events.

Examples:

* Orders
* Revenue
* Quantity sold

Typical columns:

* Foreign keys
* Numeric metrics
* Timestamps

Example:

| order_id | product_id | customer_id | revenue |
| -------- | ---------- | ----------- | ------- |
| 1001     | P101       | C501        | 42.99   |

---

## Dimension Tables

Contain descriptive business attributes.

Examples:

* Customer
* Product
* Brand
* Calendar

Example:

| customer_id | country       | region |
| ----------- | ------------- | ------ |
| C501        | United States | West   |

---

# ETL Process

This project demonstrates a full ETL workflow.

## Extract

Read raw CSV data from Databricks volume storage.

```python
spark.read.csv(...)
```

## Transform

Apply cleaning, standardization, joins, and enrichment.

Examples:

* Regex cleanup
* Region mapping
* Date formatting
* Aggregations

## Load

Write processed data as Delta tables.

```python
df.write.saveAsTable(...)
```

---

# Job Orchestration

Databricks job scheduling can automate pipeline execution.

Example production workflow:

```text
Daily Raw Data Arrival
        ↓
Bronze Notebook Runs
        ↓
Silver Notebook Runs
        ↓
Gold Notebook Runs
        ↓
Dashboards Refresh
```

This enables fully automated data pipelines.

---

# Skills Demonstrated

This project demonstrates practical experience with:

### Data Engineering

* ETL pipelines
* Medallion architecture
* Batch processing
* Workflow orchestration

### Spark / Databricks

* PySpark DataFrames
* Spark SQL
* Schema definition
* Delta Lake
* Joins and aggregations
* Partitioning concepts

### Data Modeling

* Fact tables
* Dimension tables
* OLTP vs OLAP understanding
* Star-schema concepts

---

# Key Learnings

Through this project I developed stronger intuition for:

* How Spark distributes work across partitions
* How ETL pipelines move data from raw to analytics-ready
* Why medallion architecture improves maintainability
* How fact and dimension modeling supports BI workloads
* How Databricks simplifies large-scale data engineering workflows

---


# Repository Structure

```text
ecommerce-data-engineering/
│
├── setup/
├── medallion_processing_dim/
│   ├── dim_bronze.ipynb
│   ├── dim_silver.ipynb
│   └── dim_gold.ipynb
│
├── medallion_processing_fact/
│   ├── fact_bronze.ipynb
│   ├── fact_silver.ipynb
│   └── fact_gold.ipynb
│
└── README.md
```
