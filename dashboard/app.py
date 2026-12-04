"""
Simple Real-Time E-Commerce Analytics Dashboard (Streamlit).

Connects directly to the local PostgreSQL database (`ecommerce_db`) and
displays KPIs, sales charts, valid transactions, quarantined invalid records,
aggregated summaries, and pipeline execution logs.

Run from the project root:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import os
import sys
import time

import pandas as pd
import psycopg2
import streamlit as st

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from config.config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
)

st.set_page_config(
    page_title="Real-Time E-Commerce Analytics",
    page_icon="📊",
    layout="wide",
)


def get_connection(password: str):
    """Open a PostgreSQL connection using config defaults and the given password."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=password,
    )


def run_query(conn, query: str) -> pd.DataFrame:
    """Execute a SELECT query and return the results as a pandas DataFrame."""
    return pd.read_sql_query(query, conn)


def main() -> None:
    """Render the Streamlit dashboard."""
    st.title("Real-Time E-Commerce Data Streaming & Analytics Dashboard")
    st.caption(
        "Live view of cleaned transactions, rejected records, sales summaries, "
        "and Spark pipeline logs stored in PostgreSQL."
    )

    # Sidebar controls
    st.sidebar.header("Database & Refresh Settings")
    default_pw = "" if POSTGRES_PASSWORD == "your_password_here" else POSTGRES_PASSWORD
    db_password = st.sidebar.text_input(
        "PostgreSQL Password",
        value=default_pw,
        type="password",
        help="Uses POSTGRES_PASSWORD env var / config.py if already set.",
    )
    auto_refresh = st.sidebar.checkbox("Auto-refresh", value=False)
    refresh_seconds = st.sidebar.slider("Refresh interval (seconds)", 5, 30, 10)

    if st.sidebar.button("Refresh Now"):
        st.rerun()

    if not db_password:
        st.warning(
            "Enter your PostgreSQL password in the left sidebar (or set "
            "`POSTGRES_PASSWORD` before starting Streamlit) to load data from "
            f"`{POSTGRES_DB}`."
        )
        return

    conn = None
    try:
        conn = get_connection(db_password)

        # -------------------------------------------------------------------
        # 1. Top KPI Metrics
        # -------------------------------------------------------------------
        kpi_df = run_query(
            conn,
            """
            SELECT
                COUNT(transaction_id) AS total_transactions,
                COALESCE(ROUND(SUM(amount), 2), 0.00) AS total_revenue,
                COALESCE(ROUND(AVG(amount), 2), 0.00) AS average_order_value
            FROM transactions;
            """,
        )
        quality_df = run_query(
            conn,
            """
            SELECT
                COALESCE(SUM(invalid_records), 0) AS total_invalid,
                COALESCE(SUM(duplicate_records), 0) AS total_duplicates
            FROM pipeline_logs;
            """,
        )

        col1, col2, col3, col4, col5 = st.columns(5)
        col1.metric("Total Revenue", f"${float(kpi_df['total_revenue'][0]):,.2f}")
        col2.metric("Valid Transactions", f"{int(kpi_df['total_transactions'][0]):,}")
        col3.metric(
            "Average Order Value",
            f"${float(kpi_df['average_order_value'][0]):,.2f}",
        )
        col4.metric("Rejected Records", f"{int(quality_df['total_invalid'][0]):,}")
        col5.metric(
            "Duplicates Blocked", f"{int(quality_df['total_duplicates'][0]):,}"
        )

        st.divider()

        # -------------------------------------------------------------------
        # 2. Business Analytics Charts
        # -------------------------------------------------------------------
        left_col, right_col = st.columns(2)

        with left_col:
            st.subheader("Revenue by Product Category")
            cat_df = run_query(
                conn,
                """
                SELECT
                    product_category,
                    COUNT(*) AS transactions,
                    ROUND(SUM(amount), 2) AS total_revenue
                FROM transactions
                GROUP BY product_category
                ORDER BY total_revenue DESC;
                """,
            )
            if not cat_df.empty:
                st.bar_chart(cat_df.set_index("product_category")["total_revenue"])
            else:
                st.info("No transactions ingested yet.")

        with right_col:
            st.subheader("City-Wise Revenue")
            city_df = run_query(
                conn,
                """
                SELECT
                    city,
                    SUM(total_transactions) AS transactions,
                    ROUND(SUM(total_revenue), 2) AS total_revenue
                FROM sales_summary
                GROUP BY city
                ORDER BY total_revenue DESC;
                """,
            )
            if not city_df.empty:
                st.bar_chart(city_df.set_index("city")["total_revenue"])
            else:
                st.info("No city summary data yet.")

        trend_col, pay_col = st.columns(2)

        with trend_col:
            st.subheader("Daily Revenue Trend")
            daily_df = run_query(
                conn,
                """
                SELECT
                    DATE(transaction_timestamp) AS sales_date,
                    ROUND(SUM(amount), 2) AS daily_revenue
                FROM transactions
                GROUP BY DATE(transaction_timestamp)
                ORDER BY sales_date;
                """,
            )
            if not daily_df.empty:
                st.line_chart(daily_df.set_index("sales_date")["daily_revenue"])
            else:
                st.info("No daily trend data yet.")

        with pay_col:
            st.subheader("Payment Method Distribution")
            pay_df = run_query(
                conn,
                """
                SELECT
                    payment_method,
                    COUNT(*) AS transaction_count,
                    ROUND(SUM(amount), 2) AS total_revenue
                FROM transactions
                GROUP BY payment_method
                ORDER BY transaction_count DESC;
                """,
            )
            if not pay_df.empty:
                st.bar_chart(pay_df.set_index("payment_method")["transaction_count"])
            else:
                st.info("No payment method data yet.")

        st.subheader("Top 5 Selling Products")
        top_products_df = run_query(
            conn,
            """
            WITH product_sales AS (
                SELECT
                    product_id,
                    product_category,
                    COUNT(transaction_id) AS total_orders,
                    SUM(quantity) AS total_units_sold,
                    ROUND(SUM(amount), 2) AS total_revenue
                FROM transactions
                GROUP BY product_id, product_category
            )
            SELECT
                RANK() OVER (ORDER BY total_revenue DESC, total_units_sold DESC) AS rank,
                product_id,
                product_category,
                total_orders,
                total_units_sold,
                total_revenue
            FROM product_sales
            ORDER BY rank, product_id
            LIMIT 5;
            """,
        )
        st.dataframe(top_products_df, use_container_width=True, hide_index=True)

        st.divider()

        # -------------------------------------------------------------------
        # 3. Full Table Explorer Tabs (All Data)
        # -------------------------------------------------------------------
        st.subheader("All Pipeline Tables")
        tab_tx, tab_rej, tab_sum, tab_logs = st.tabs(
            [
                "Valid Transactions",
                "Rejected Transactions",
                "Sales Summary",
                "Pipeline Logs",
            ]
        )

        with tab_tx:
            tx_df = run_query(
                conn,
                """
                SELECT *
                FROM transactions
                ORDER BY ingested_at DESC
                LIMIT 200;
                """,
            )
            st.dataframe(tx_df, use_container_width=True, hide_index=True)

        with tab_rej:
            rej_reason_df = run_query(
                conn,
                """
                SELECT rejection_reason, COUNT(*) AS count
                FROM rejected_transactions
                GROUP BY rejection_reason
                ORDER BY count DESC;
                """,
            )
            if not rej_reason_df.empty:
                st.write("**Rejection Breakdown**")
                st.dataframe(rej_reason_df, use_container_width=True, hide_index=True)

            rej_df = run_query(
                conn,
                """
                SELECT *
                FROM rejected_transactions
                ORDER BY rejected_at DESC
                LIMIT 200;
                """,
            )
            st.dataframe(rej_df, use_container_width=True, hide_index=True)

        with tab_sum:
            sum_df = run_query(
                conn,
                """
                SELECT *
                FROM sales_summary
                ORDER BY summary_date DESC, total_revenue DESC;
                """,
            )
            st.dataframe(sum_df, use_container_width=True, hide_index=True)

        with tab_logs:
            logs_df = run_query(
                conn,
                """
                SELECT *
                FROM pipeline_logs
                ORDER BY execution_timestamp DESC
                LIMIT 100;
                """,
            )
            st.dataframe(logs_df, use_container_width=True, hide_index=True)

    except psycopg2.Error as exc:
        st.error(
            f"Could not query PostgreSQL (`{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}`): {exc}\n\n"
            "Make sure PostgreSQL is running, `ecommerce_db` exists, and `database/create_tables.sql` has been applied."
        )
    finally:
        if conn is not None:
            conn.close()

    if auto_refresh:
        time.sleep(refresh_seconds)
        st.rerun()


if __name__ == "__main__":
    main()
