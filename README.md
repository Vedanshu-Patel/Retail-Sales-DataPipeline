# Retail Daily Sales ETL Pipeline

A comprehensive data engineering pipeline for processing retail sales and inventory data using Apache Airflow, Apache NiFi, PySpark, and HDFS.

## Overview

This project implements an end-to-end ETL (Extract, Transform, Load) pipeline that:
- Generates simulated retail sales and inventory data using Apache Airflow
- Ingests data into HDFS using Apache NiFi
- Processes the data using PySpark to compute sales summaries
- Stores processed results in HDFS as Parquet files
- Exports processed data back to local file system using Apache NiFi
- Orchestrates the workflow using Apache Airflow

## Project Structure

```
Project/
├── dags/
│   └── data_dag.py          # Airflow DAG for data generation and orchestration
├── process_sales.py          # PySpark ETL script for sales data processing
├── Data flow  # Project documentation screenshot
└── README.md                # This file
```

## Components

### 1. Airflow DAG (`dags/data_dag.py`)

The Airflow DAG orchestrates the daily data pipeline with the following tasks:

- **Task: `generate_simulated_data`**
  - Generates simulated retail sales and inventory CSV files
  - Creates data for 10 stores (S001-S010) and 50 items (I0001-I0050)
  - Generates 100 random sales transactions per day
  - Creates inventory records for all store-item combinations
  - Outputs: `sales_data.csv` and `inventory_data.csv`

- **Task: `move_to_nifi_dir`**
  - Copies generated CSV files to the NiFi watch directory
  - Files are placed in `/home/admin/project/data/` for NiFi to pick up
  - Triggers the NiFi data ingestion flow

**Schedule**: Runs daily (`@daily`)


### 2. Apache NiFi (Data Ingestion & Export)

Apache NiFi serves as both the data ingestion and export layer in this pipeline:

**Data Ingestion Flow:**
- **Watch Directory**: Monitors `/home/admin/project/data/` for new CSV files
- **File Ingestion**: Automatically picks up `sales_data.csv` and `inventory_data.csv`
- **HDFS Upload**: Transfers files to HDFS at `hdfs://localhost:9000/data/`
- **Flow Management**: Handles file processing, error handling, and data routing

**Data Export Flow:**
- **HDFS Monitoring**: Monitors HDFS for new processed Parquet files in `/data/processed_sales/`
- **File Retrieval**: Retrieves processed Parquet files from HDFS
- **Local Export**: Writes processed data back to local file system
- **Destination**: Exports to a configured local directory (e.g., `/home/admin/project/processed/`)

**NiFi Flow Configuration:**

*Ingestion Flow:*
- Use `ListFile` processor to list files in the NiFi directory 
- Use `GetFile` processor to monitor and read CSV files from the directory
- Use `PutHDFS` processor to upload CSV files to HDFS
- Configure processors to handle file format validation and error routing

*Export Flow:*
- Use `ListHDFS` processor to list Parquet files in `hdfs://localhost:9000/data/processed_sales/`
- Use `GetHDFS` processor to read Parquet files from HDFS
- Use `PutFile` processor to write files to local file system
- Configure processors to handle Parquet format and maintain date partitions

### 3. PySpark ETL Script (`process_sales.py`)

The PySpark script performs the following operations:

1. **Data Ingestion**
   - Reads sales data from HDFS: `hdfs://localhost:9000/data/sales_data.csv`
   - Reads inventory data from HDFS: `hdfs://localhost:9000/data/inventory_data.csv`

2. **Data Transformation**
   - Casts numeric fields (quantity_sold, price, stock) to appropriate types
   - Joins sales and inventory data on `date`, `store_id`, and `item_id`
   - Aggregates data to compute:
     - Total quantity sold per item/store/day
     - Total sales amount (quantity × price)
     - Total stock per item/store/day

3. **Data Output**
   - Writes processed results as Parquet format
   - Partitions output by `date` for efficient querying
   - Output location: `hdfs://localhost:9000/data/processed_sales`




### 3. Running the Pipeline

#### Option 1: Using Airflow (Recommended)

The DAG will automatically run daily. You can also trigger it manually from the Airflow UI:
- Navigate to `http://localhost:8080`
- Find the `daily_sales_pipeline` DAG
- Click "Trigger DAG"

#### Option 2: Manual Execution

1. Generate data (or use Airflow task):
```bash
python -c "from dags.data_dag import generate_data; generate_data()"
```

2. Move files to NiFi directory (or let Airflow do it):
```bash
cp /tmp/retail_data/*.csv /home/admin/project/data/
```

3. NiFi will automatically ingest files to HDFS (or manually upload):
```bash
hdfs dfs -put /tmp/retail_data/sales_data.csv /data/
hdfs dfs -put /tmp/retail_data/inventory_data.csv /data/
```

4. Run PySpark ETL:
```bash
spark-submit process_sales.py
```

5. NiFi will automatically export processed Parquet files from HDFS to local file system (or manually download):
```bash
hdfs dfs -get /data/processed_sales /home/admin/project/processed/
```

## Data Schema

### Sales Data (`sales_data.csv`)
- `date`: Transaction date (YYYY-MM-DD)
- `store_id`: Store identifier (e.g., S001)
- `item_id`: Item identifier (e.g., I0001)
- `quantity_sold`: Number of items sold (integer)
- `price`: Price per item (double)

### Inventory Data (`inventory_data.csv`)
- `date`: Inventory date (YYYY-MM-DD)
- `store_id`: Store identifier (e.g., S001)
- `item_id`: Item identifier (e.g., I0001)
- `stock`: Current stock level (integer)

### Processed Output (Parquet)
- `date`: Date partition
- `store_id`: Store identifier
- `item_id`: Item identifier
- `total_quantity_sold`: Aggregated quantity sold
- `total_sales_amount`: Total sales revenue (quantity × price)
- `total_stock`: Current stock level
