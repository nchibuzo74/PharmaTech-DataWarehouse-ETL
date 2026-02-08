# ETL Pipeline Project: Sales & Invoice Data Processing

## 📋 Project Overview
This project implements a **batch ETL pipeline** for processing client sales and invoice data from source systems to analytical databases. The pipeline follows a **medallion architecture** (Bronze → Silver → Gold layers) with incremental data loading capabilities.

## 🏗️ Architecture

Source Files → Bronze (Raw) → Silver (Cleaned) → Gold (Aggregated)
↓ ↓ ↓ ↓
Excel PostgreSQL PostgreSQL PostgreSQL
Files (Staging) (Processed) (Analytical)


### Data Flow:
1. **Bronze Layer**: Raw data ingestion
2. **Silver Layer**: Data cleaning and transformation
3. **Gold Layer**: Business-level aggregates and reporting views

## 📁 Project Structure

├── 📊 Data Processing (Jupyter Notebooks)
│ ├── ddl_bronze_clients_base.ipynb # Client base table creation
│ ├── ddl_bronze_invoice.ipynb # Invoice data ingestion
│ ├── ddl_bronze_sales.ipynb # Sales data ingestion
│ ├── ddl_silver_invoice.ipynb # Invoice data transformation
│ ├── ddl_silver_sales.ipynb # Sales data transformation
│ ├── incremental_load_staging_invoice.ipynb # Incremental ETL for invoices
│ └── incremental_load_staging_sales.ipynb # Incremental ETL for sales
│
├── 🗄️ Database Scripts (SQL)
│ ├── ddl_gold.sql # Gold layer table definitions
│ ├── setup_bronze_invoice.sql # Bronze invoice schema setup
│ ├── setup_bronze_sales.sql # Bronze sales schema setup
│ ├── setup_silver_clients_base.sql # Silver client base setup
│ ├── setup_silver_invoice.sql # Silver invoice schema setup
│ ├── setup_silver_sales.sql # Silver sales schema setup
│ ├── sp_load_bronze_invoice.sql # Stored procedure for invoice load
│ ├── sp_load_bronze_sales.sql # Stored procedure for sales load
│ ├── incremental_load_staging_invoice.sql # SQL for incremental invoice load
│ ├── incremental_load_staging_sales.sql # SQL for incremental sales load
│ ├── quality_checks_gold.sql # Data quality validations
│ └── validation.sql # General validation queries
│
├── ⚙️ Automation Scripts
│ ├── run_etl_invoice.bat # Windows batch for invoice ETL
│ └── run_etl_sales.bat # Windows batch for sales ETL
│
└── 📄 Configuration
├── .gitignore # Git ignore rules
└── README.md # This file