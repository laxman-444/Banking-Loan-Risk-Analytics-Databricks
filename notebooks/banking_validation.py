# Databricks notebook source
# Post-pipeline validation task (runs after the Lakeflow pipeline in the Workflow)

tables = [
    "bronze_customers", "bronze_loans", "bronze_repayments", "bronze_collections",
    "silver_customers", "silver_loans", "silver_repayments", "silver_collections",
    "silver_customers_rejected", "silver_loans_rejected",
    "silver_repayments_rejected", "silver_collections_rejected",
    "gold_portfolio_summary", "gold_repayment_performance",
    "gold_overdue_aging", "gold_collection_performance",
]

for table_name in tables:
    df = spark.table(f"banking.default.{table_name}")
    print(table_name, "Rows:", df.count())
