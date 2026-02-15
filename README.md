# Snowflake Global Sales Data Pipeline

## Overview

This project implements an end-to-end **Data Engineering pipeline** in **Snowflake using Snowpark Python**.
The pipeline ingests multi-format sales data (CSV, JSON, Parquet) from multiple countries (India, USA, France), standardizes inconsistent schemas, and produces analytics-ready datasets.

The design follows the **Medallion Architecture**:

**RAW → TRANSFORMED → CURATED**


## Data Flow

### 1. RAW Layer (Bronze)

* Load files from external stage
* Supports multiple formats:

  * CSV (India)
  * Parquet (USA)
  * JSON (France)
* Stores unprocessed structured data

**Goal:** Preserve source data exactly as received


### 2. TRANSFORMED Layer (Silver)

* Standardize schema across countries
* Clean phone numbers to international format
* Split mobile specifications into attributes:

  * Brand
  * Model
  * RAM
  * Storage
  * Color
* Handle missing values
* Merge all countries into a unified global dataset

**Goal:** Create consistent and clean dataset


### 3. CURATED Layer (Gold)

Analytics-ready tables created:

1. **Delivered Orders Dataset**
2. **Brand-wise Sales Aggregation**
3. **Country Quarterly Sales Aggregation**

**Goal:** Business-ready reporting tables


## Tech Stack

* Snowflake
* Snowpark Python
* SQL


## Project Structure

```
snowflake-sales-pipeline
│
├── scripts/
│   ├── Raw layer code.py
│   ├── Transformed layer code.py
│   └── Curated layer code.py
│
├── sql/
│   └── Setup db.sql
│
├── screenshots/
│
├── requirements.txt
└── README.md
```
## Key Features

* Multi-format ingestion (CSV, JSON, Parquet)
* Schema normalization across countries
* Data enrichment (country detection from phone numbers)
* Feature engineering on product attributes
* Analytical aggregations for reporting


