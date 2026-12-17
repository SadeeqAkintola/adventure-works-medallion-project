# AdventureWorks DW Medallion Lakehouse on Google Cloud: Complete End-to-End Tutorial

[![CI Pipeline](https://github.com/SadeeqAkintola/adventure-works-medallion-project/actions/workflows/ci.yml/badge.svg)](https://github.com/SadeeqAkintola/adventure-works-medallion-project/actions)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/release/python-3120/)
[![BigQuery](https://img.shields.io/badge/Google_Cloud-BigQuery-4285F4?logo=google-cloud&logoColor=white)](https://cloud.google.com/bigquery)
[![Dataflow](https://img.shields.io/badge/Google_Cloud-Dataflow-FF6F00?logo=apache-beam&logoColor=white)](https://cloud.google.com/dataflow)
[![dbt](https://img.shields.io/badge/dbt-BigQuery-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)

An enterprise-grade, step-by-step guide to building a modern **Medallion Lakehouse (Bronze 🥉 $\rightarrow$ Silver 🥈 $\rightarrow$ Gold 🥇)** on **Google Cloud Platform (BigQuery + Cloud Storage + Dataflow + dbt)** using the Microsoft **AdventureWorks Data Warehouse** dataset.

This tutorial is written as a **comprehensive, painstakingly curated, zero-to-hero walkthrough** for data engineers, analysts, and students who want to reproduce this entire modern data stack from scratch without relying on AI assistants.

---

## Table of Contents

1. [Architectural Overview & Design Principles](#1-architectural-overview--design-principles)
2. [The Data Source: Deep Dive into AdventureWorks DW](#2-the-data-source-deep-dive-into-adventureworks-dw)
3. [Prerequisites & Google Cloud Environment Setup](#3-prerequisites--google-cloud-environment-setup)
4. [Step 1: Provisioning Cloud Infrastructure (GCS & BigQuery)](#4-step-1-provisioning-cloud-infrastructure-gcs--bigquery)
5. [Step 2: Raw Ingestion into Google Cloud Storage](#5-step-2-raw-ingestion-into-google-cloud-storage)
6. [Step 3: Building the Bronze Layer (Raw Ingestion & Audit Trails)](#6-step-3-building-the-bronze-layer-raw-ingestion--audit-trails)
7. [Step 4: Setting up dbt (Data Build Tool) on BigQuery](#7-step-4-setting-up-dbt-data-build-tool-on-bigquery)
8. [Step 5: Building the Silver Layer (Cleansing & Conforming)](#8-step-5-building-the-silver-layer-cleansing--conforming)
9. [Step 6: Building the Gold Layer (Persona-Driven Business Marts)](#9-step-6-building-the-gold-layer-persona-driven-business-marts)
10. [Step 7: Data Quality Testing & Integrity Assertions](#10-step-7-data-quality-testing--integrity-assertions)
11. [Step 8: End-to-End Validation & Reconciliation](#11-step-8-end-to-end-validation--reconciliation)
12. [Step 9: Production CI/CD with GitHub Actions](#12-step-9-production-cicd-with-github-actions)
13. [Troubleshooting & Common Pitfalls](#13-troubleshooting--common-pitfalls)
14. [Repository Structure](#14-repository-structure)

---

## 1. Architectural Overview & Design Principles

### What is the Medallion Lakehouse Architecture?

The Medallion pattern organizes data into three distinct stages of refinement:

```mermaid
flowchart TD
    subgraph Sources["Raw Data Sources"]
        S1["Microsoft AdventureWorks DW\n(28 Raw Pipe-Delimited CSVs + DDL)"]
    end

    subgraph Storage["Google Cloud Storage (GCS)"]
        GCS["gs://{project}-adventureworks-raw-london/\nraw/adventureworks/*.csv"]
    end

    subgraph BigQuery["Google BigQuery (europe-west2 London)"]
        subgraph Bronze["🥉 Bronze Layer (adventureworks_bronze)"]
            B["Raw Tables (26 tables)\n• 1:1 Schema from Source\n• Ingestion Timestamps\n• Source File Tracking\n• UUID Row Identifiers"]
        end

        subgraph Silver["🥈 Silver Layer (adventureworks_silver)"]
            SD["Conformed Dimensions (7 Models)\n• dim_customers, dim_products, dim_resellers\n• dim_employees, dim_dates, dim_territories"]
            SF["Cleaned & Enriched Facts (5 Models)\n• fact_internet_sales, fact_reseller_sales\n• fact_product_inventory, fact_finance_ledger\n• Monthly Partitioning & Key Clustering"]
        end

        subgraph Gold["🥇 Gold Layer (adventureworks_gold)"]
            G1["📊 mart_sales_executive_overview\n(Omni-channel sales, revenue, profit, margins)"]
            G2["👥 mart_customer_360_rfm\n(RFM segmentation, customer lifetime value)"]
            G3["📦 mart_inventory_supply_chain\n(Valuation, stockout risk, reorder alerts)"]
            G4["💼 mart_sales_rep_quota_performance\n(Attainment %, variance, rep rankings)"]
            G5["💰 mart_finance_pnl_summary\n(P&L General Ledger, Actual vs Budget)"]
        end
    end

    S1 -->|Upload| GCS
    GCS -->|Batch Load / Beam Ingestion| B
    B -->|dbt run (Silver)| SD & SF
    SD & SF -->|dbt run (Gold)| G1 & G2 & G3 & G4 & G5
```

### Why Choose This Stack?

1. **Google BigQuery**: A fully-managed, serverless petabyte-scale data warehouse with native SQL, automatic storage management, and sub-second querying through partition and cluster pruning.
2. **Google Cloud Storage (GCS)**: Scalable object storage acting as our durable data lake landing zone.
3. **dbt-bigquery (Data Build Tool)**: The industry standard for SQL-first ELT (Extract, Load, Transform), enabling version-controlled transformations, automated dependency DAGs, and testing.
4. **Apache Beam / Google Cloud Dataflow**: Scalable data processing engine for parallel ETL, schema mapping, and Dead-Letter Queue (DLQ) error handling.
5. **Python 3.12**: Modern Python runtime for automation scripts and data loading pipelines.

---

## 2. The Data Source: Deep Dive into AdventureWorks DW

### Background & Schema Origin
**AdventureWorks** is the canonical relational database provided by Microsoft representing a fictional multinational manufacturer and distributor of bicycles, parts, and accessories.

- **Official Release Download**: [AdventureWorksDW Data Warehouse Install Script (ZIP)](https://github.com/microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorksDW-data-warehouse-install-script.zip)
- **Original Schema Documentation**: [AdventureWorks Data Warehouse Schema Reference](https://cursos.virtual.uniandes.edu.co/isis3301/wp-content/uploads/sites/208/2019/08/adventureworks.pdf)

### Data Files & Quirks
The dataset includes raw pipe-delimited text files (`.csv`) alongside an installation DDL script (`instawdbdw.sql`):

| File Category | Example Tables | Record Counts | Description |
| :--- | :--- | :---: | :--- |
| **Dimension Tables** | `DimCustomer.csv`, `DimProduct.csv`, `DimReseller.csv`, `DimEmployee.csv`, `DimDate.csv` | 10 to 18,484 rows | Entities capturing customer profiles, product hierarchies, staff directories, and a 10-year daily date dimension. |
| **Sales Facts** | `FactInternetSales.csv`, `FactResellerSales.csv` | 60,398 / 60,855 rows | Transactional order lines spanning direct e-commerce and B2B wholesale channels. |
| **Operational Facts** | `FactProductInventory.csv`, `FactFinance.csv`, `FactCurrencyRate.csv` | 39,409 to 776,286 rows | Daily snapshot inventory levels across warehouse locations, general ledger financial bookings, and daily exchange rates. |

#### ⚠️ Critical Real-World Data Quirks Handled in This Project:
1. **Pipe Delimiters (`|`)**: Values are separated by pipes (`|`) rather than commas, with optional double-quoted text containing internal commas.
2. **Binary Null Bytes (`0x00` / `\x00`)**: In `DimProduct.csv` and `DimEmployee.csv`, SQL Server exports binary image columns (`LargePhoto`, `EmployeePhoto`) containing raw null bytes that corrupt standard CSV parsers unless cleaned before loading.
3. **Implicit Date Formats**: Dates are stored in `YYYY-MM-DD` and `YYYY-MM-DD HH:MM:SS` formats with integer date surrogate keys (`YYYYMMDD`).

---

## 3. Prerequisites & Google Cloud Environment Setup

### 3.1 Software Requirements
Ensure you have the following installed on your local machine:
- **Operating System**: macOS, Linux, or Windows (WSL2 recommended)
- **Python**: Version `3.12` or higher (`python3 --version`)
- **Git**: Version `2.30+` (`git --version`)
- **Google Cloud SDK (`gcloud`)**: Latest version ([Installation Guide](https://cloud.google.com/sdk/docs/install))

### 3.2 Setting Up Google Cloud Authentication

1. Open your terminal and log in to your Google Cloud account:
   ```bash
   gcloud auth login
   ```
2. Set your active Google Cloud Project ID (replace `YOUR_PROJECT_ID` with your project name):
   ```bash
   gcloud config set project YOUR_PROJECT_ID
   ```
3. Generate **Application Default Credentials (ADC)** so Python client libraries and dbt can authenticate seamlessly:
   ```bash
   gcloud auth application-default login
   ```
4. Enable the necessary Google Cloud APIs:
   ```bash
   gcloud services enable \
     bigquery.googleapis.com \
     storage.googleapis.com \
     dataflow.googleapis.com \
     logging.googleapis.com
   ```

> [!NOTE]
> *Placeholder: Screenshot of Google Cloud Console with BigQuery and Cloud Storage APIs enabled.*  
> `![GCP APIs Enabled](docs/images/01_gcp_apis_enabled.png)`

### 3.3 Cloning the Project & Installing Python Dependencies

```bash
# Clone the repository
git clone https://github.com/SadeeqAkintola/adventure-works-medallion-project.git
cd adventure-works-medallion-project

# Create a clean Python 3.12 virtual environment
python3.12 -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# Upgrade pip and install all required packages
pip install --upgrade pip
pip install -r requirements.txt
```

---

## 4. Step 1: Provisioning Cloud Infrastructure (GCS & BigQuery)

We will provision our resources in the **London region (`europe-west2`)**:
1. **Google Cloud Storage Bucket**: `gs://{PROJECT_ID}-adventureworks-raw-london`
2. **BigQuery Bronze Dataset**: `{PROJECT_ID}.adventureworks_bronze`
3. **BigQuery Silver Dataset**: `{PROJECT_ID}.adventureworks_silver`
4. **BigQuery Gold Dataset**: `{PROJECT_ID}.adventureworks_gold`

### Automated Provisioning
Run the provisioning script:
```bash
python scripts/01_setup_gcp_resources.py --project-id=YOUR_PROJECT_ID --location=europe-west2
```

### Manual Verification in Cloud Console
You can verify the created datasets using the `bq` CLI:
```bash
bq ls --project_id=YOUR_PROJECT_ID
```
Expected output:
```
       datasetId
 -----------------------
  adventureworks_bronze
  adventureworks_silver
  adventureworks_gold
```

> [!NOTE]
> *Placeholder: Screenshot of BigQuery Studio in the Google Cloud Console showing the three datasets in `europe-west2`.*  
> `![BigQuery Datasets List](docs/images/02_bigquery_datasets.png)`

---

## 5. Step 2: Raw Ingestion into Google Cloud Storage

Before loading into BigQuery, all raw source files are uploaded to our Cloud Storage data lake landing zone.

```bash
python scripts/02_upload_raw_to_gcs.py \
  --project-id=YOUR_PROJECT_ID \
  --data-dir=./AdventureWorksDW-data-warehouse-install-script \
  --remote-prefix=raw/adventureworks \
  --workers=8
```

### How the Uploader Works
The script utilizes Python's `concurrent.futures.ThreadPoolExecutor` to stream all 30 CSV files to GCS in parallel, completing in under 5 seconds.

You can verify the files in GCS:
```bash
gcloud storage ls gs://YOUR_PROJECT_ID-adventureworks-raw-london/raw/adventureworks/
```

> [!NOTE]
> *Placeholder: Screenshot of Google Cloud Storage bucket showing all `.csv` files uploaded under the `raw/adventureworks/` prefix.*  
> `![GCS Raw Bucket Contents](docs/images/03_gcs_raw_files.png)`

---

## 6. Step 3: Building the Bronze Layer (Raw Ingestion & Audit Trails)

The **Bronze Layer** stores the raw data exactly as received from the source system, augmented with metadata audit columns to establish lineage.

### Audit Columns Injected:
- `_ingested_at`: UTC timestamp indicating exactly when the row entered the data lake.
- `_source_file`: Full URI (`gs://...`) of the source file.
- `_raw_row_id`: Unique UUID generated at load time for end-to-end traceability.

### 6.1 Sanitizing Binary Photo Dumps
Run the pre-cleansing script to strip SQL Server binary null bytes from `DimProduct.csv` and `DimEmployee.csv` and load all tables:
```bash
python scripts/load_bronze_tables.py --project-id=YOUR_PROJECT_ID --location=europe-west2
python scripts/clean_and_load_remaining.py
```

### 6.2 Verifying Bronze Row Counts
Once loaded, you should have **26 Bronze tables** in `adventureworks_bronze`:

```sql
SELECT table_name, row_count, size_bytes / 1024 / 1024 AS size_mb
FROM `YOUR_PROJECT_ID.adventureworks_bronze.__TABLES__`
ORDER BY row_count DESC;
```

| Table Name | Raw Row Count |
| :--- | :---: |
| `FactProductInventory` | **776,286** |
| `FactInternetSalesReason` | **64,515** |
| `FactResellerSales` | **60,855** |
| `FactInternetSales` | **60,398** |
| `FactFinance` | **39,409** |
| `DimCustomer` | **18,484** |
| `FactCurrencyRate` | **14,264** |
| `DimDate` | **3,652** |
| `DimReseller` | **701** |
| `DimProduct` | **606** |
| `DimEmployee` | **296** |

> [!NOTE]
> *Placeholder: Screenshot of BigQuery Studio querying the `adventureworks_bronze` dataset showing tables and preview data.*  
> `![BigQuery Bronze Preview](docs/images/04_bronze_tables_preview.png)`

---

## 7. Step 4: Setting up dbt (Data Build Tool) on BigQuery

We use **dbt** to manage all transformations between Bronze $\rightarrow$ Silver $\rightarrow$ Gold.

### 7.1 dbt Project Configuration (`dbt_project.yml`)
Located at `dbt_adventureworks/dbt_project.yml`, this file defines model materializations and custom schemas:

```yaml
name: 'adventureworks_dw'
version: '1.0.0'
config-version: 2

profile: 'adventureworks_dw'

model-paths: ["models"]
macro-paths: ["macros"]

models:
  adventureworks_dw:
    silver:
      +materialized: table
      +schema: silver
    gold:
      +materialized: table
      +schema: gold
```

### 7.2 Custom Schema Macro (`macros/generate_schema_name.sql`)
By default, dbt prefixes custom schemas (e.g. `adventureworks_silver_silver`). We override this behavior using a macro so tables are written directly into `adventureworks_silver` and `adventureworks_gold`:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif custom_schema_name == 'silver' -%}
        adventureworks_silver
    {%- elif custom_schema_name == 'gold' -%}
        adventureworks_gold
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

### 7.3 Testing Connection
Verify that dbt communicates with BigQuery:
```bash
cd dbt_adventureworks
dbt debug --profiles-dir .
```
You should see: `All checks passed! Connection test: [OK connection ok]`.

---

## 8. Step 5: Building the Silver Layer (Cleansing & Conforming)

The **Silver Layer** standardizes data types, resolves surrogate keys, cleans categorical fields, and applies BigQuery performance optimizations (**partitioning** and **clustering**).

### 8.1 BigQuery Optimization Strategies
- **Partitioning**: Large fact tables (`fact_internet_sales`, `fact_reseller_sales`, `fact_product_inventory`, `fact_finance_ledger`) are partitioned by date columns (`order_date`, `movement_date`, `entry_date`) using `MONTH` granularity. This limits query scanning costs.
- **Clustering**: Tables are clustered by frequently filtered foreign keys (`customer_key`, `product_key`, `reseller_key`).

### 8.2 Dimension Models Overview (`models/silver/`)
1. [`dim_customers.sql`](dbt_adventureworks/models/silver/dim_customers.sql): Cleans names, formats marital status and gender, computes income tiers, and joins geography hierarchy. Clustered by `[geography_key, education_level, occupation]`.
2. [`dim_products.sql`](dbt_adventureworks/models/silver/dim_products.sql): Resolves product subcategories and categories, standardizes margins, calculates standard margin %, and tracks active vs discontinued items.
3. [`dim_resellers.sql`](dbt_adventureworks/models/silver/dim_resellers.sql): Normalizes business types (Value Added Reseller, Specialty Bike Shop, Warehouse), revenue tiers, and geographical locations.
4. [`dim_employees.sql`](dbt_adventureworks/models/silver/dim_employees.sql): Cleans job titles, departments, salaried/commission flags, and reporting managers.
5. [`dim_dates.sql`](dbt_adventureworks/models/silver/dim_dates.sql): Conforms date keys, fiscal quarters, week numbers, and month names.
6. [`dim_sales_territories.sql`](dbt_adventureworks/models/silver/dim_sales_territories.sql): Regional hierarchy covering North America, Europe, and Pacific.
7. [`dim_promotions.sql`](dbt_adventureworks/models/silver/dim_promotions.sql): Promotion types, discount percentages, and validity date windows.

### 8.3 Fact Models Overview (`models/silver/`)
1. [`fact_internet_sales.sql`](dbt_adventureworks/models/silver/fact_internet_sales.sql): Direct-to-consumer B2C e-commerce orders.
2. [`fact_reseller_sales.sql`](dbt_adventureworks/models/silver/fact_reseller_sales.sql): B2B distributor and retail channel sales with wholesale discounts and carrier tracking.
3. [`fact_product_inventory.sql`](dbt_adventureworks/models/silver/fact_product_inventory.sql): Daily balance snapshots (776k+ rows) tracking stock on hand and unit costs.
4. [`fact_finance_ledger.sql`](dbt_adventureworks/models/silver/fact_finance_ledger.sql): General ledger financial transactions categorized by account type.
5. [`fact_sales_quota.sql`](dbt_adventureworks/models/silver/fact_sales_quota.sql): Sales representative quarterly targets.

---

## 9. Step 6: Building the Gold Layer (Persona-Driven Business Marts)

The **Gold Layer** contains pre-aggregated, denormalized, and business-focused analytical data marts designed for direct consumption by BI dashboards (Looker, Power BI, Tableau), FP&A teams, and machine learning pipelines.

```mermaid
flowchart LR
    SilverDims["Silver Dimensions\n(Customers, Products, Dates,\nResellers, Employees, Territories)"]
    SilverFacts["Silver Facts\n(Internet Sales, Reseller Sales,\nInventory, Finance, Quotas)"]

    SilverDims & SilverFacts --> M1["📊 mart_sales_executive_overview\n(Omni-channel revenue, gross profit, margin %, AOV)"]
    SilverDims & SilverFacts --> M2["👥 mart_customer_360_rfm\n(Recency, Frequency, Monetary segmentation, LTV)"]
    SilverDims & SilverFacts --> M3["📦 mart_inventory_supply_chain\n(Valuation, stockout risk, reorder alerts)"]
    SilverDims & SilverFacts --> M4["💼 mart_sales_rep_quota_performance\n(Attainment %, variance, rankings)"]
    SilverDims & SilverFacts --> M5["💰 mart_finance_pnl_summary\n(P&L statement, Actual vs Budget)"]
```

### Mart 1: Executive Commercial Overview (`mart_sales_executive_overview`)
- **Target Audience**: Chief Commercial Officer (CCO), VP of Sales, Executive Board.
- **Key Business Logic**: Unifies direct online B2C sales and wholesale B2B reseller sales into a single omni-channel mart (**121,253 order lines**).
- **Core KPIs**: Gross Sales, Net Revenue, COGS, Gross Profit Margin %, Average Order Value (AOV).

### Mart 2: Customer 360 & RFM Segmentation (`mart_customer_360_rfm`)
- **Target Audience**: Chief Marketing Officer (CMO), Retention & CRM Teams.
- **Key Business Logic**: Analyzes every registered customer (**18,484 profiles**) across Recency (days since last purchase), Frequency (total lifetime orders), and Monetary Value (total lifetime spend).
- **Segments Assigned**:
  - `🏆 Champions`: High frequency, top spenders, bought recently.
  - `⭐ Loyal Customers`: Consistent purchase history, responsive to promotions.
  - `⚠️ At Risk`: High previous spend, no purchase in over 180 days.
  - `💤 Hibernating / Lost`: Infrequent buyers, dormant for > 365 days.
  - `🌱 Promising / New`: Recent first-time purchasers.

### Mart 3: Supply Chain & Inventory Health (`mart_inventory_supply_chain`)
- **Target Audience**: VP of Supply Chain, Warehouse Operations Directors.
- **Key Business Logic**: Analyzes **776,286 daily inventory snapshots**, tracks ending balances vs safety stock thresholds, and computes:
  - `inventory_valuation`: `units_balance * unit_cost`
  - `is_stockout_risk`: `units_balance <= safety_stock_level`
  - `is_reorder_triggered`: `units_balance <= reorder_point`

### Mart 4: Sales Representative Quota Attainment (`mart_sales_rep_quota_performance`)
- **Target Audience**: VP of Sales Operations, Regional Sales Managers.
- **Key Business Logic**: Matches quarterly sales quota targets against actual closed reseller revenue for all sales reps, computing:
  - `quota_attainment_pct`: `(actual_reseller_sales / quota_amount) * 100`
  - `performance_tier`: *Exceeded Quota (>100%), On Target (80-100%), Needs Improvement (<80%)*.

### Mart 5: Finance & P&L Statement (`mart_finance_pnl_summary`)
- **Target Audience**: Chief Financial Officer (CFO), Financial Planning & Analysis (FP&A).
- **Key Business Logic**: Summarizes **39,409 General Ledger bookings** into formatted income statement line items comparing Actual, Budget, and Forecast figures.

---

## 10. Step 7: Data Quality Testing & Integrity Assertions

dbt enables automated testing to guarantee data integrity across surrogate keys, non-null constraints, and referential relationships.

### Running Transformations & Tests
Execute the automated bash runner:
```bash
./scripts/04_run_dbt_transformations.sh
```

Or execute directly inside `dbt_adventureworks/`:
```bash
cd dbt_adventureworks
dbt run --profiles-dir .
dbt test --profiles-dir .
```

### Test Results Breakdown:
```
11:31:51  1 of 19 START test not_null_dim_customers_customer_key ......... [PASS]
11:31:52  2 of 19 START test unique_dim_customers_customer_key ........... [PASS]
11:31:52  3 of 19 START test not_null_dim_products_product_key ........... [PASS]
11:31:52  4 of 19 START test unique_dim_products_product_key ............. [PASS]
11:31:53  5 of 19 START test not_null_fact_internet_sales_order_line .... [PASS]
11:31:53  6 of 19 START test unique_fact_internet_sales_order_line ....... [PASS]
11:31:54  7 of 19 START test not_null_mart_customer_360_rfm_customer_key . [PASS]
...
11:31:54  Done. PASS=19 WARN=0 ERROR=0 SKIP=0 TOTAL=19
```

> [!NOTE]
> *Placeholder: Screenshot of terminal / dbt Cloud output displaying 19/19 tests passing.*  
> `![dbt Test Results](docs/images/05_dbt_test_results.png)`

---

## 11. Step 8: End-to-End Validation & Reconciliation

Run the reconciliation health-check script to verify row counts and data volumes across all three layers of the Medallion Lakehouse:

```bash
python scripts/validate_medallion.py --project-id=YOUR_PROJECT_ID
```

### Expected Output Report:
```
==================================================
AdventureWorks Medallion Reconciliation Report
GCP Project: YOUR_PROJECT_ID
==================================================

📂 Bronze (Raw) [`adventureworks_bronze`]:
   • FactProductInventory                :  776,286 rows | 157.69 MB
   • FactInternetSalesReason             :   64,515 rows |  10.89 MB
   • FactResellerSales                   :   60,855 rows |  25.04 MB
   • FactInternetSales                   :   60,398 rows |  22.75 MB
   • FactFinance                         :   39,409 rows |   7.67 MB
   • DimCustomer                         :   18,484 rows |   7.35 MB
   • FactCurrencyRate                    :   14,264 rows |   2.52 MB
   • DimDate                             :    3,652 rows |   1.01 MB

📂 Silver (Cleaned & Conformed) [`adventureworks_silver`]:
   • dim_customers                       :   18,484 rows |   5.71 MB
   • dim_dates                           :    3,652 rows |   0.49 MB
   • dim_employees                       :      296 rows |   0.07 MB
   • dim_products                        :      606 rows |   0.17 MB
   • fact_finance_ledger                 :   39,409 rows |   3.31 MB
   • fact_internet_sales                 :   60,398 rows |  18.32 MB
   • fact_product_inventory              :  776,286 rows |  71.07 MB
   • fact_reseller_sales                 :   60,855 rows |  18.96 MB
   • fact_sales_quota                    :      163 rows |   0.01 MB

📂 Gold (Business Marts) [`adventureworks_gold`]:
   • mart_customer_360_rfm               :   18,484 rows |   8.28 MB
   • mart_finance_pnl_summary            :   39,409 rows |   4.98 MB
   • mart_inventory_supply_chain         :  776,286 rows | 126.27 MB
   • mart_sales_executive_overview       :  121,253 rows |  40.10 MB
   • mart_sales_rep_quota_performance    :      163 rows |   0.03 MB

✅ Verification query completed.
```

---

## 12. Step 9: Production CI/CD with GitHub Actions

This repository includes a continuous integration pipeline configured at `.github/workflows/ci.yml`.

Whenever code is pushed or a pull request is opened, GitHub Actions automatically:
1. Provisions a clean Ubuntu environment with **Python 3.12**.
2. Installs `dbt-bigquery` and Apache Beam dependencies.
3. Compiles and parses all dbt models (`dbt parse --profiles-dir .`) to catch syntax or dependency errors.
4. Validates schema extraction and table mappings against SQL DDL.

```yaml
name: CI Pipeline

on:
  push:
    branches: [ main, master ]
  pull_request:
    branches: [ main, master ]

jobs:
  validate:
    name: Validate dbt & Dataflow Pipeline
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.12'
      - name: Install Dependencies
        run: |
          pip install -r requirements.txt
      - name: Validate dbt Project Syntax
        run: |
          cd dbt_adventureworks
          dbt parse --profiles-dir .
      - name: Validate Schema Mapping
        run: |
          python scripts/extract_schemas.py
```

> [!NOTE]
> *Placeholder: Screenshot of GitHub Actions showing a successful green checkmark on the CI pipeline.*  
> `![GitHub Actions CI Success](docs/images/06_github_actions_ci.png)`

---

## 13. Troubleshooting & Common Pitfalls

### Issue 1: `google.auth.exceptions.DefaultCredentialsError`
- **Cause**: Application Default Credentials have not been initialized.
- **Fix**: Run `gcloud auth application-default login` in your terminal.

### Issue 2: `Cannot read field: binary null byte (0x00)`
- **Cause**: `DimProduct.csv` and `DimEmployee.csv` contain SQL Server raw image binary null characters.
- **Fix**: Run `python scripts/clean_and_load_remaining.py` which strips `0x00` bytes before loading to BigQuery.

### Issue 3: BigQuery Dataset Region Mismatch (`404 Dataset not found`)
- **Cause**: The GCS bucket and BigQuery datasets are in different geographical regions.
- **Fix**: Ensure `--location=europe-west2` is consistently used across all scripts and in `dbt_adventureworks/profiles.yml`.

---

## 14. Repository Structure

```
adventure-works-medallion-project/
├── .github/
│   └── workflows/
│       └── ci.yml                   # Automated CI workflow
├── AdventureWorksDW-data-warehouse-install-script/ # Raw dataset
│   ├── instawdbdw.sql               # SQL Server DDL installation script
│   └── *.csv                        # 30 pipe-delimited raw data files
├── dataflow/                        # Apache Beam Ingestion Engine
│   ├── config/
│   │   └── table_schemas.py         # Explicit BigQuery schemas for all tables
│   ├── pipeline.py                  # Main Beam ingestion pipeline
│   └── requirements.txt
├── dbt_adventureworks/              # dbt-bigquery Project
│   ├── dbt_project.yml              # dbt project settings
│   ├── profiles.yml                 # BigQuery europe-west2 profile
│   ├── macros/
│   │   └── generate_schema_name.sql # Custom dataset naming macro
│   └── models/
│       ├── staging/
│       │   └── sources.yml          # Bronze source declarations
│       ├── silver/                  # Cleaned & conformed models (dim_*, fact_*)
│       │   ├── dim_customers.sql
│       │   ├── dim_products.sql
│       │   ├── dim_resellers.sql
│       │   ├── dim_employees.sql
│       │   ├── dim_dates.sql
│       │   ├── dim_sales_territories.sql
│       │   ├── dim_promotions.sql
│       │   ├── fact_internet_sales.sql
│       │   ├── fact_reseller_sales.sql
│       │   ├── fact_product_inventory.sql
│       │   ├── fact_sales_quota.sql
│       │   └── fact_finance_ledger.sql
│       ├── gold/                    # Persona analytical marts
│       │   ├── mart_sales_executive_overview.sql
│       │   ├── mart_customer_360_rfm.sql
│       │   ├── mart_inventory_supply_chain.sql
│       │   ├── mart_sales_rep_quota_performance.sql
│       │   └── mart_finance_pnl_summary.sql
│       └── schema_tests.yml         # 19 data quality assertions
├── docs/
│   ├── architecture.md              # Architecture deep-dive
│   ├── data_dictionary.md           # Schema & field catalog
│   └── images/                      # UI screenshots & placeholders
├── scripts/
│   ├── 01_setup_gcp_resources.py    # Provision GCS bucket & BigQuery datasets
│   ├── 02_upload_raw_to_gcs.py      # Multi-threaded GCS upload
│   ├── 03_run_dataflow_migration.py # Dataflow runner
│   ├── 04_run_dbt_transformations.sh# dbt execute & test runner
│   ├── clean_and_load_remaining.py  # Binary null-byte cleanser & loader
│   ├── extract_schemas.py           # SQL DDL to BigQuery schema extractor
│   ├── load_bronze_tables.py        # Bronze loader with audit metadata
│   └── validate_medallion.py        # Lakehouse reconciliation report
├── requirements.txt
└── README.md
```

---

## Author
- **Sadeeq Akintola** - [GitHub Profile](https://github.com/SadeeqAkintola)
