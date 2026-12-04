# Power BI Dashboard Setup Guide

This guide explains how to connect **Power BI Desktop** to your local **PostgreSQL** database (`ecommerce_db`) and build the **Real-Time E-Commerce Analytics Dashboard**.

> **Note:** This repository provides the PostgreSQL schema, analytics SQL queries, and Power BI setup blueprint. A `.pbix` report file and dashboard screenshots are not bundled in the repository; follow the steps below in Power BI Desktop (Windows) to build the report directly against your live local PostgreSQL tables.

---

## 1. Prerequisites

1. **PostgreSQL** is running locally with `ecommerce_db` populated by `consumer/spark_consumer.py`.
2. **Power BI Desktop** is installed ([powerbi.microsoft.com/desktop](https://powerbi.microsoft.com/en-us/desktop/)).
3. If Power BI Desktop asks for the PostgreSQL data provider (**Npgsql**), install the Npgsql MSI from [github.com/npgsql/npgsql/releases](https://github.com/npgsql/npgsql/releases) (check the **Npgsql GAC Installation** option during setup) and restart Power BI Desktop.

---

## 2. Connect Power BI Desktop to PostgreSQL

1. Open **Power BI Desktop**.
2. Click **Get Data** -> **Database** -> **PostgreSQL database** -> **Connect**.
3. Enter your local connection details:
   - **Server:** `localhost` (or `localhost:5432`)
   - **Database:** `ecommerce_db`
   - **Data Connectivity mode:**
     - **Import** (recommended for fast local slicing and manual/scheduled refresh), or
     - **DirectQuery** (recommended if you want charts to query PostgreSQL live on refresh).
4. *(Optional)* Expand **Advanced options** and paste a custom **SQL statement** from Section 4 below, or click **OK** to select tables directly (`transactions`, `sales_summary`, `rejected_transactions`, `pipeline_logs`).
5. Under **Database** authentication, enter your PostgreSQL username (e.g., `postgres`) and password, then click **Connect**.
6. In the **Navigator** window, select the tables/queries and click **Load**.

---

## 3. Recommended Dashboard Layout

Organize a single clean overview page with KPI cards across the top, trend/category charts in the middle, and product/city/payment breakdowns below:

```text
+--------------------+--------------------+--------------------+
|  Total Revenue     | Total Transactions | Average Order Value|
|  (Card Visual)     | (Card Visual)      | (Card Visual)      |
+--------------------+--------------------+--------------------+
|  Daily Revenue Chart (Line Chart)       | Revenue by Category|
|                                         | (Clustered Bar)    |
+-----------------------------------------+--------------------+
|  Top Five Products | City-wise Sales    | Payment Method     |
|  (Bar / Table)     | (Clustered Column) | (Donut Chart)      |
+--------------------+--------------------+--------------------+
```

Add a **Date Slicer** on `DATE(transaction_timestamp)` (or `summary_date`) if you want interactive date filtering across visuals.

---

## 4. SQL Queries for Each Visualization

You can load the `transactions` and `sales_summary` tables directly and build visuals in Power BI, **or** paste these exact SQL queries into **Get Data -> PostgreSQL -> Advanced options -> SQL statement** (or save them as PostgreSQL `VIEW`s).

### 4.1 Total Revenue KPI (Card Visual)
```sql
SELECT
    COALESCE(ROUND(SUM(amount), 2), 0.00) AS total_revenue
FROM transactions;
```
- **Visual:** Card
- **Field:** `total_revenue` (format as Currency)

---

### 4.2 Total Transactions KPI (Card Visual)
```sql
SELECT
    COUNT(transaction_id) AS total_transactions
FROM transactions;
```
- **Visual:** Card
- **Field:** `total_transactions` (format as Whole Number with thousand separator)

---

### 4.3 Average Order Value KPI (Card Visual)
```sql
SELECT
    COALESCE(ROUND(AVG(amount), 2), 0.00) AS average_order_value
FROM transactions;
```
- **Visual:** Card
- **Field:** `average_order_value` (format as Currency)

---

### 4.4 Daily Revenue Chart (Line Chart)
```sql
SELECT
    DATE(transaction_timestamp) AS sales_date,
    COUNT(transaction_id) AS total_transactions,
    ROUND(SUM(amount), 2) AS daily_revenue
FROM transactions
GROUP BY DATE(transaction_timestamp)
ORDER BY sales_date;
```
- **Visual:** Line Chart
- **X-axis:** `sales_date`
- **Y-axis:** `daily_revenue`
- **Tooltips:** `total_transactions`

---

### 4.5 Revenue by Category (Clustered Bar / Column Chart)
```sql
SELECT
    product_category,
    COUNT(transaction_id) AS total_transactions,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(amount), 2) AS total_revenue
FROM transactions
GROUP BY product_category
ORDER BY total_revenue DESC;
```
- **Visual:** Clustered Bar Chart
- **Y-axis:** `product_category`
- **X-axis:** `total_revenue`

---

### 4.6 Top Five Products (Horizontal Bar Chart / Table)
```sql
WITH product_sales AS (
    SELECT
        product_id,
        product_category,
        COUNT(transaction_id) AS total_orders,
        SUM(quantity) AS total_units_sold,
        ROUND(SUM(amount), 2) AS total_revenue
    FROM transactions
    GROUP BY product_id, product_category
),
ranked_products AS (
    SELECT
        product_id,
        product_category,
        total_orders,
        total_units_sold,
        total_revenue,
        RANK() OVER (ORDER BY total_revenue DESC, total_units_sold DESC) AS revenue_rank
    FROM product_sales
)
SELECT
    revenue_rank,
    product_id,
    product_category,
    total_orders,
    total_units_sold,
    total_revenue
FROM ranked_products
WHERE revenue_rank <= 5
ORDER BY revenue_rank, product_id;
```
- **Visual:** Clustered Bar Chart or Table
- **Y-axis / Columns:** `product_id`, `product_category`, `total_units_sold`, `total_revenue`

---

### 4.7 City-Wise Sales (Clustered Column Chart / Map)
```sql
SELECT
    city,
    SUM(total_transactions) AS total_transactions,
    SUM(total_quantity) AS total_units_sold,
    ROUND(SUM(total_revenue), 2) AS total_revenue
FROM sales_summary
GROUP BY city
ORDER BY total_revenue DESC;
```
- **Visual:** Clustered Column Chart (or Filled Map with `city` set to Data Category: *City*)
- **X-axis:** `city`
- **Y-axis:** `total_revenue`

---

### 4.8 Payment Method Distribution (Donut Chart)
```sql
SELECT
    payment_method,
    COUNT(transaction_id) AS transaction_count,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS transaction_share_pct
FROM transactions
GROUP BY payment_method
ORDER BY transaction_count DESC;
```
- **Visual:** Donut Chart
- **Legend:** `payment_method`
- **Values:** `transaction_count` (or `total_revenue`)

---

## 5. Optional: Monitoring Pipeline Health in Power BI

You can also add a **Data Quality** page or KPI card using `pipeline_logs` and `rejected_transactions`:
```sql
SELECT
    processing_status,
    COUNT(*) AS batches,
    SUM(records_received) AS total_received,
    SUM(valid_records) AS total_valid,
    SUM(invalid_records) AS total_invalid,
    SUM(duplicate_records) AS total_duplicates
FROM pipeline_logs
GROUP BY processing_status;
```
