"""Bronze layer: raw ingestion with Auto Loader. All columns kept as strings."""
from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

SOURCE_PATH = "/Volumes/banking/banking_schema/landing/"


def read_csv(file_name):
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )


def add_bronze_metadata(df):
    return (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )


@dp.table(name="bronze_customers")
def bronze_customers():
    return add_bronze_metadata(read_csv("customers.csv"))


@dp.table(name="bronze_loans")
def bronze_loans():
    return add_bronze_metadata(read_csv("loans.csv"))


@dp.table(name="bronze_repayments")
def bronze_repayments():
    return add_bronze_metadata(read_csv("repayments.csv"))


@dp.table(name="bronze_collections")
def bronze_collections():
    return add_bronze_metadata(read_csv("collections.csv"))
