# ETL Pipeline Project: Sales & Invoice Data Processing

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## 📋 Project Overview

A **batch ETL pipeline** for processing client sales and invoice data from source systems into an analytical database. The pipeline follows a **medallion architecture** (Bronze → Silver → Gold) with incremental data-loading and change-data-capture (CDC) support.

**Database:** PostgreSQL 14+ (tested on 18)

## 🏗️ Architecture

```
Source Files  →  Bronze (Raw)  →  Silver (Cleaned)  →  Gold (Aggregated)
     ↓              ↓                  ↓                    ↓
  Excel        PostgreSQL          PostgreSQL           PostgreSQL
  Files        (Staging)           (Processed)          (Analytical)
```

### Data Flow

1. **Bronze Layer** — raw data ingestion with metadata + SCD Type 2 history
2. **Silver Layer** — data cleaning, standardization, validation, and quality scoring
3. **Gold Layer** — business-level aggregates and reporting views

## 📁 Project Structure

```
etl-pipeline/
├── 📊 Data Processing (Jupyter Notebooks)
│   ├── ddl_bronze_clients_base.ipynb        # Client base table creation
│   ├── ddl_bronze_invoice.ipynb             # Invoice data ingestion
│   ├── ddl_bronze_sales.ipynb               # Sales data ingestion
│   ├── ddl_silver_invoice.ipynb             # Invoice data transformation
│   ├── ddl_silver_sales.ipynb               # Sales data transformation
│   ├── incremental_load_staging_invoice.ipynb
│   └── incremental_load_staging_sales.ipynb
│
├── 🗄️ Database Scripts (SQL)
│   ├── ddl.gold.sql                          # Gold layer table definitions
│   ├── setup_bronze_invoice.sql
│   ├── setup_bronze_sales.sql
│   ├── setup_silver_clients_base.sql
│   ├── setup_silver_invoice.sql
│   ├── setup_silver_sales.sql
│   ├── sp_load_bronze_invoice.sql
│   ├── sp_load_bronze_sales.sql
│   ├── incremental_load_staging_invoice.sql
│   ├── incremental_load_staging_sales.sql
│   ├── quality_checks_gold.sql
│   └── validation.sql
│
├── ⚙️ Automation Scripts
│   ├── run_etl_invoice.bat
│   └── run_etl_sales.bat
│
└── 📄 Configuration
    ├── .gitignore
    ├── config.env.example
    ├── LICENSE
    └── README.md
```

## 🚀 Setup

### 1. Clone the repo

```bash
git clone https://github.com/<your-username>/etl-pipeline.git
cd etl-pipeline
```

### 2. Install dependencies

```bash
pip install office365-rest-python-client pandas sqlalchemy psycopg2-binary openpyxl python-dotenv
```

### 3. Configure environment

Copy `config.env.example` to `config.env` and fill in your local paths:

```bash
cp config.env.example config.env
```

Also create a `.env` file for the notebooks (see `.env.example`):

```env
ODOO_INVOICE_WEBHOOK_URL=https://your-instance.odoo.com/webhooks/data/XXX?name=invoice&secrete=REPLACE_ME
ODOO_SALES_WEBHOOK_URL=https://your-instance.odoo.com/webhooks/data/XXX?name=Sales+Order&secrete=REPLACE_ME

POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=your_datawarehouse
POSTGRES_USER=postgres
POSTGRES_PASSWORD=REPLACE_ME

CLIENT_EXCEL_PATH=C:\path\to\Client Sheet Account.xlsx
```

> ⚠️ **Never commit `.env` or `config.env`.** They are git-ignored — only the `.example` templates are tracked.

### 4. Initialize the database

```bash
# Create schemas and tables (run in order)
psql -U postgres -d <your_database> -f setup_bronze_invoice.sql
psql -U postgres -d <your_database> -f setup_bronze_sales.sql
psql -U postgres -d <your_database> -f setup_silver_clients_base.sql
psql -U postgres -d <your_database> -f setup_silver_invoice.sql
psql -U postgres -d <your_database> -f setup_silver_sales.sql
psql -U postgres -d <your_database> -f incremental_load_staging_invoice.sql
psql -U postgres -d <your_database> -f incremental_load_staging_sales.sql
```

## ▶️ Running the Pipeline

### Option A — Windows batch runners (recommended)

```bat
run_etl_invoice.bat
run_etl_sales.bat
```

Each runner executes three notebooks in sequence:

1. **Bronze** — `ddl_bronze_*.ipynb`
2. **Staging (incremental)** — `incremental_load_staging_*.ipynb`
3. **Silver** — `ddl_silver_*.ipynb`

Logs are written to the directory configured by `LOG_DIR` in `config.env`.

### Option B — Manual (Jupyter)

Run the notebooks in this order:

1. `ddl_bronze_invoice.ipynb` (or `sales`)
2. `incremental_load_staging_invoice.ipynb` (or `sales`)
3. `ddl_silver_invoice.ipynb` (or `sales`)
4. `ddl.gold.sql` — create gold tables after silver is populated

## 🧪 Data Quality Checks

```sql
-- Bronze quality
SELECT * FROM bronze.sp_validate_data_quality('<batch_id>');

-- Silver quality
SELECT * FROM silver.sp_validate_data_quality();

-- Gold uniqueness checks
\i quality_checks_gold.sql
```

## 📊 Layer-by-Layer Summary

| Layer | Schema | Main Tables | Key Features |
|---|---|---|---|
| **Bronze** | `bronze` | `bronze_invoice`, `bronze_sales`, `clients_base` | Raw ingestion + metadata + SCD Type 2 |
| **Silver** | `silver` | `silver_invoice`, `silver_sales`, `clients_base` | Cleaning, validation, quality scoring |
| **Gold** | `gold` | `fact_invoice`, `fact_sales`, `dim_customer` | Surrogate keys, denormalized dimensions |

## 🔄 Incremental Load (CDC)

The pipeline uses a **staging-table + hash-based change detection** pattern:

1. Webhook data → `bronze.*_staging`
2. Row hash (`MD5`) computed per record for change detection
3. `sp_incremental_load_staging_*()` compares hashes:
   - **New** → `INSERT`
   - **Changed** → expire old row (`_is_current = FALSE`), `INSERT` new version
   - **Deleted** → soft-delete (`_is_current = FALSE`, `_change_type = 'DELETE'`)
   - **Unchanged** → skipped

SCD Type 2 columns tracked on every bronze/silver row:

| Column | Purpose |
|---|---|
| `_row_hash` | MD5 of business columns |
| `_is_current` | Active version flag |
| `_valid_from` | Start of validity |
| `_valid_to` | End of validity (`9999-12-31` = current) |
| `_change_type` | `INSERT` / `UPDATE` / `DELETE` |

## 🔐 Security

- All credentials and secrets live in `.env` / `config.env` (git-ignored)
- Only `.example` templates are committed
- Data files (`*.csv`, `*.xlsx`, `data/`, `output/`) are git-ignored
- Power BI files (`*.pbit`, `*.pbix`) and model artifacts (`*.pkl`, `*.joblib`) are git-ignored
- No real customer names, webhook URLs, or passwords in source code

## 📄 License

MIT — see [LICENSE](LICENSE) for details.
