# Real-Time E-Commerce Data Streaming and Analytics Platform

An internship-ready, beginner-to-intermediate **Real-Time E-Commerce Data Engineering Project** that streams simulated online retail transactions through **Apache Kafka**, processes and validates them in real time using **PySpark Structured Streaming**, stores clean, quarantined, aggregated, and operational data in **PostgreSQL**, and prepares business analytics with **SQL** and **Power BI** — running 100% locally without Docker, Kubernetes, dbt, Airflow, or cloud infrastructure.

> **Base Repository Credit:** Upgraded from [absonkab/data-engineering-ecommerce](https://github.com/absonkab/data-engineering-ecommerce) by retaining modular ingestion and data-quality patterns while simplifying the infrastructure to a clean local Python + Kafka + PySpark + PostgreSQL + Power BI stack.

---

## 1. Business Problem

Modern e-commerce platforms generate thousands of orders every minute across multiple cities, product categories, and payment channels. Without a real-time data pipeline:
- Business teams wait hours or days for batch reports to track revenue, top-selling products, and payment trends.
- Dirty upstream data (missing customer/transaction IDs, negative prices, zero quantities, malformed timestamps) and network retries (duplicate events) silently corrupt revenue metrics.
- Pipeline operators lack visibility into how many records succeeded, failed validation, or were deduplicated.

---

## 2. Project Objectives

1. **Simulate real-time e-commerce traffic** in Python, including intentional data-quality anomalies and duplicate transactions.
2. **Stream events reliably** through an Apache Kafka topic (`ecommerce_transactions`).
3. **Clean, validate, and deduplicate** streaming JSON events in PySpark Structured Streaming micro-batches with checkpoint recovery.
4. **Persist structured data in PostgreSQL** across four tables (`transactions`, `rejected_transactions`, `pipeline_logs`, `sales_summary`) with primary-key and check constraints.
5. **Enable business reporting** with analytical SQL queries (CTEs, `JOIN`s, `GROUP BY`, window functions) and a Power BI Desktop setup guide.

---

## 3. Technology Stack

| Technology | Role in Pipeline | Why It Was Chosen |
|---|---|---|
| **Python** | Transaction generator, Kafka producer, modular processing, and pytest tests | Readable, standard language for data engineering ingestion and PySpark |
| **Apache Kafka** | Distributed message broker (`ecommerce_transactions` topic) | Decouples event producers from stream consumers and buffers traffic |
| **PySpark Structured Streaming** | Real-time micro-batch consumer, cleaning, validation, and deduplication | Industry-standard engine for scalable stream processing with checkpointing |
| **PostgreSQL** | Relational serving database (`ecommerce_db`) | Strong ACID guarantees, `PRIMARY KEY` / `CHECK` constraints, and `ON CONFLICT` support |
| **SQL** | Table DDL, analytical queries, and KPI reporting | Expressive aggregations using CTEs, `JOIN`s, and window functions |
| **Power BI Desktop** | Interactive BI dashboards connected to PostgreSQL | Widely used visualization layer for business stakeholders |
| **pytest** | Unit testing for cleaning, validation, and duplicate detection | Simple, automated verification of data quality rules |

---

## 4. Architecture Diagram

```mermaid
flowchart LR
    GEN["Python Transaction Generator (Valid, Invalid & Duplicate Events)"] --> PROD["Kafka Producer (JSON Serializer)"]
    PROD --> KAFKA["Apache Kafka Broker (Topic: ecommerce_transactions)"]
    KAFKA --> SPARK["PySpark Structured Streaming (10s Micro-Batches + Checkpointing)"]
    SPARK --> CLEAN["Data Cleaning & Validation"]
    CLEAN -->|"Valid Records"| DEDUP["Duplicate Detection (Spark + Postgres ON CONFLICT)"]
    CLEAN -->|"Invalid Records"| REJECT["PostgreSQL: rejected_transactions"]
    DEDUP --> TXN["PostgreSQL: transactions"]
    DEDUP --> SUMM["PostgreSQL: sales_summary"]
    SPARK --> LOGS["PostgreSQL: pipeline_logs"]
    TXN --> SQL["SQL Analytics Queries"]
    SUMM --> SQL
    SQL --> PBI["Power BI Desktop Dashboard"]
```

---

## 5. Project Folder Structure

```text
Real-Time-Ecommerce-Data-Pipeline/
├── producer/
│   ├── __init__.py
│   ├── transaction_generator.py   # Generates valid, invalid, and duplicate transactions
│   └── kafka_producer.py          # Publishes JSON transactions to Kafka with logging
├── consumer/
│   ├── __init__.py
│   └── spark_consumer.py          # Spark Structured Streaming job + PostgreSQL loader
├── processing/
│   ├── __init__.py
│   ├── data_cleaning.py           # Whitespace trimming, casing, null & timestamp handling
│   ├── data_validation.py         # Splits valid vs invalid records + rejection_reason
│   └── duplicate_detection.py     # Batch & watermarked streaming deduplication
├── database/
│   ├── create_tables.sql          # DDL for all 4 PostgreSQL tables
│   └── analytics_queries.sql      # Business KPI & monitoring SQL queries
├── dashboard/
│   ├── app.py                     # Live Streamlit web dashboard connected to PostgreSQL
│   └── powerbi_setup.md           # Step-by-step Power BI connection & SQL guide
├── tests/
│   ├── conftest.py                # Shared local SparkSession fixture
│   ├── test_validation.py         # Unit tests for nulls, amounts, quantities, valid rows
│   └── test_duplicates.py         # Unit tests for batch and streaming deduplication
├── config/
│   ├── __init__.py
│   ├── config.example.py          # Safe template configuration
│   └── config.py                  # Active local config (reads env vars safely)
├── logs/                          # Runtime producer and consumer logs (*.log ignored)
├── requirements.txt               # Python dependencies
├── README.md
└── .gitignore
```

---

## 6. Installation Instructions (Local Setup — No Docker)

### 6.1 Java Setup (Required for Kafka and PySpark)
Install **Java JDK 17** (for example from [adoptium.net](https://adoptium.net/)) and verify:
```powershell
java -version
```

### 6.2 Python Environment Setup
Install **Python 3.10+** (on Windows, check **"Add python.exe to PATH"** during installation), then create a virtual environment and install dependencies from the project root:

**Windows (PowerShell):**
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**macOS / Linux:**
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 6.3 Apache Kafka Setup (KRaft Mode — No ZooKeeper Needed)
1. Download the **Binary downloads** (Scala 2.13) release from [kafka.apache.org/downloads](https://kafka.apache.org/downloads).
2. Extract it to a short path without spaces, such as `C:\kafka` (Windows) or `~/kafka` (macOS/Linux).
3. Format storage once and start the broker:

**Windows (PowerShell inside `C:\kafka`):**
```powershell
$env:KAFKA_HEAP_OPTS = "-Xmx1G -Xms1G"
$CLUSTER_ID = .\bin\windows\kafka-storage.bat random-uuid
.\bin\windows\kafka-storage.bat format --standalone -t $CLUSTER_ID -c .\config\server.properties
.\bin\windows\kafka-server-start.bat .\config\server.properties
```
*(Setting `KAFKA_HEAP_OPTS` avoids the `wmic` not recognized error on Windows 11. On Kafka 3.x, use `.\config\kraft\server.properties` instead of `.\config\server.properties`.)*

**macOS / Linux (inside `~/kafka`):**
```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties
bin/kafka-server-start.sh config/kraft/server.properties
```

### 6.4 PostgreSQL Setup
1. Install **PostgreSQL** locally ([postgresql.org/download](https://www.postgresql.org/download/)).
2. Create the database and tables:
   ```powershell
   psql -U postgres -c "CREATE DATABASE ecommerce_db;"
   psql -U postgres -d ecommerce_db -f database/create_tables.sql
   ```
3. Set your PostgreSQL password safely via an environment variable (recommended) or `.env` file instead of hardcoding secrets:
   ```powershell
   $env:POSTGRES_PASSWORD = "your_local_postgres_password"
   ```

### 6.5 PySpark Setup
- `pyspark` is installed via `requirements.txt`.
- On first run, `consumer/spark_consumer.py` automatically downloads the Kafka connector package (`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`) using internet access.
- **Windows checkpoint note:** If Spark reports a missing `winutils.exe` / `HADOOP_HOME` error when creating `checkpoints/ecommerce_stream`, download `winutils.exe` (Hadoop 3.x) into `C:\hadoop\bin\winutils.exe` and set:
  ```powershell
  $env:HADOOP_HOME = "C:\hadoop"
  ```

---

## 7. How to Run the Complete Pipeline

1. **Terminal 1 — Start Apache Kafka** (inside `C:\kafka`):
   ```powershell
   .\bin\windows\kafka-server-start.bat .\config\kraft\server.properties
   ```
2. **Terminal 2 — Start PySpark Streaming Consumer** (inside project root with `venv` active):
   ```powershell
   $env:POSTGRES_PASSWORD = "your_local_postgres_password"
   python consumer/spark_consumer.py
   ```
3. **Terminal 3 — Start Kafka Transaction Producer** (inside project root with `venv` active):
   ```powershell
   python producer/kafka_producer.py
   ```
   *(Quick test batch: `python producer/kafka_producer.py --count 20 --delay 0.5`)*
4. **Terminal 4 — Query PostgreSQL Results:**
   ```powershell
   psql -U postgres -d ecommerce_db -f database/analytics_queries.sql
   ```

---

## 8. Sample Transaction Input

**Valid transaction JSON sent by `producer/kafka_producer.py`:**
```json
{
  "transaction_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "customer_id": "CUST-1042",
  "product_id": "PROD-118",
  "product_category": "Electronics",
  "quantity": 2,
  "amount": 249.5,
  "city": "Bengaluru",
  "payment_method": "UPI",
  "transaction_timestamp": "2026-12-03T18:00:00+00:00"
}
```

**Intentional invalid transaction examples (for data-quality testing):**
```json
{
  "transaction_id": "3c4e2a10-1122-4f99-8a31-77a91b2201aa",
  "customer_id": "CUST-1099",
  "product_id": "PROD-105",
  "product_category": "Clothing",
  "quantity": 0,
  "amount": -42.5,
  "city": "Mumbai",
  "payment_method": "Credit Card",
  "transaction_timestamp": "not-a-valid-timestamp"
}
```

**Intentional duplicate transaction:** Re-sends an earlier valid transaction with the exact same `transaction_id`.

---

## 9. Sample Processed Output

After Spark processes a micro-batch, data lands across four PostgreSQL tables:

- **`transactions`** (clean, unique orders):
  `transaction_id='9b1deb4d-...' | customer_id='CUST-1042' | product_category='Electronics' | quantity=2 | amount=249.50 | city='Bengaluru' | payment_method='UPI'`
- **`rejected_transactions`** (quarantined invalid records):
  `transaction_id='3c4e2a10-...' | rejection_reason='invalid_quantity' | raw_payload='{...}'`
- **`sales_summary`** (incremental daily aggregates):
  `summary_date='2026-12-03' | product_category='Electronics' | city='Bengaluru' | total_transactions=1 | total_quantity=2 | total_revenue=249.50`
- **`pipeline_logs`** (micro-batch audit trail):
  `batch_id=1 | records_received=10 | valid_records=7 | invalid_records=2 | duplicate_records=1 | processing_status='SUCCESS'`

---

## 10. Data Quality Features

- **Data Cleaning (`processing/data_cleaning.py`):** Trims leading/trailing spaces, converts blank IDs to `NULL`, standardizes `product_category` and `city` to Title Case, preserves `UPI` uppercase, fills missing non-key text with `"Unknown"`, preserves `raw_timestamp`, and casts `quantity` (`INT`), `amount` (`DOUBLE`), and `transaction_timestamp` (`TIMESTAMP`).
- **Data Validation (`processing/data_validation.py`):** Enforces non-null `transaction_id`, `customer_id`, `product_id`, valid timestamp, `quantity > 0`, and `amount > 0`. Invalid records are routed to `rejected_transactions` with an explicit `rejection_reason`.
- **Two-Layer Deduplication (`processing/duplicate_detection.py` + PostgreSQL):**
  1. Intra-batch deduplication via Spark `dropDuplicates(["transaction_id"])` (plus watermarked `deduplicate_streaming()` helper).
  2. Cross-batch deduplication via PostgreSQL `PRIMARY KEY (transaction_id)` and `INSERT ... ON CONFLICT (transaction_id) DO NOTHING RETURNING ...` so `sales_summary` never double-counts duplicates.
- **Checkpointing:** Spark stores committed Kafka offsets in `checkpoints/ecommerce_stream`, allowing clean crash recovery without losing or duplicating offsets.

---

## 11. SQL Analytics

See [database/analytics_queries.sql](file:///c:/Users/Nikhil/Documents/Data%20Platform/database/analytics_queries.sql) for ready-to-run queries covering:
- Total Revenue, Total Transactions, and Average Order Value
- Top 5 Selling Products (`CTE` + `RANK()` window function)
- Revenue by Product Category (`CTE` + `LEFT JOIN` with `rejected_transactions` + `SUM(...) OVER ()` share %)
- City-Wise Revenue (`DENSE_RANK()` on `sales_summary`)
- Daily Sales Trends (`SUM(...) OVER` cumulative revenue + `LAG()` day-over-day comparison)
- Payment Method Distribution & Pipeline Health Monitoring

---

## 12. Dashboard Options (Web UI + Power BI)

### Option A: Live Local Web Dashboard (Streamlit)
You can view all KPIs, charts, valid transactions, rejected records, sales summaries, and pipeline logs directly in your browser without opening Power BI Desktop:
```powershell
streamlit run dashboard/app.py
```
Then open `http://localhost:8501` in your browser and enter your PostgreSQL password in the sidebar (or set `$env:POSTGRES_PASSWORD` beforehand).

### Option B: Power BI Desktop
See [dashboard/powerbi_setup.md](file:///c:/Users/Nikhil/Documents/Data%20Platform/dashboard/powerbi_setup.md) for step-by-step instructions to connect Power BI Desktop to local PostgreSQL (`ecommerce_db`) along with the exact SQL query for every KPI card and chart.

---

## 13. Testing Instructions

- **Test the transaction generator standalone (no Kafka/Spark/PostgreSQL required):**
  ```powershell
  python producer/transaction_generator.py
  ```
- **Run PySpark unit tests (`pytest`):**
  ```powershell
  pytest -v
  ```
  Covers valid transaction acceptance, null/empty field detection, negative/zero amount detection, invalid quantity detection, and batch/streaming duplicate detection.

---

## 14. Future Improvements

- Add a dead-letter Kafka topic (`ecommerce_transactions_dlq`) alongside the `rejected_transactions` table.
- Add product master and customer dimension tables in PostgreSQL for richer star-schema analytics.
- Schedule automated data-quality summary alerts when `invalid_records` exceeds a threshold in `pipeline_logs`.
- Export a pre-built `.pbix` Power BI template once connected to a live dataset.
