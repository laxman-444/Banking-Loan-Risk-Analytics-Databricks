"""Gold layer: business metrics built only from validated Silver data."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

REPORT_DATE = "2026-06-30"  # last day covered by the dataset


# ---------- A. Portfolio Summary ----------
@dp.materialized_view(name="gold_portfolio_summary")
def gold_portfolio_summary():
    df = spark.read.table("silver_loans")
    df = df.withColumn("disbursement_month", F.trunc("disbursement_date", "month"))
    return (
        df.groupBy("disbursement_month", "branch_id", "branch_name", "loan_type")
        .agg(
            F.count("loan_id").alias("total_loans"),
            F.round(F.sum("loan_amount"), 2).alias("total_disbursed_amount"),
            F.round(F.sum("emi_amount"), 2).alias("total_monthly_emi"),
            F.round(F.avg("interest_rate"), 2).alias("avg_interest_rate"),
            F.sum(F.when(F.col("loan_status") == "ACTIVE", 1).otherwise(0)).alias("active_loans"),
            F.sum(F.when(F.col("loan_status") == "CLOSED", 1).otherwise(0)).alias("closed_loans"),
            F.sum(F.when(F.col("loan_status") == "DEFAULTED", 1).otherwise(0)).alias("defaulted_loans"),
        )
    )


# ---------- B. Repayment Performance ----------
@dp.materialized_view(name="gold_repayment_performance")
def gold_repayment_performance():
    repayments = spark.read.table("silver_repayments")
    loans = spark.read.table("silver_loans")
    df = repayments.join(
        loans.select("loan_id", "branch_id", "branch_name", "loan_type"),
        on="loan_id", how="left"
    )
    df = (
        df.withColumn("due_month", F.trunc("due_date", "month"))
          .withColumn("branch_id", F.coalesce(F.col("branch_id"), F.lit("UNKNOWN")))
          .withColumn("branch_name", F.coalesce(F.col("branch_name"), F.lit("Unknown")))
          .withColumn("loan_type", F.coalesce(F.col("loan_type"), F.lit("UNKNOWN")))
    )
    return (
        df.groupBy("due_month", "branch_id", "branch_name", "loan_type")
        .agg(
            F.count("repayment_id").alias("emis_due"),
            F.sum(F.when(F.col("repayment_status") == "PAID", 1).otherwise(0)).alias("paid_on_time"),
            F.sum(F.when(F.col("repayment_status") == "LATE", 1).otherwise(0)).alias("paid_late"),
            F.sum(F.when(F.col("repayment_status") == "PARTIAL", 1).otherwise(0)).alias("partially_paid"),
            F.sum(F.when(F.col("repayment_status") == "OVERDUE", 1).otherwise(0)).alias("overdue_emis"),
            F.round(F.sum("emi_amount"), 2).alias("total_emi_due"),
            F.round(F.sum("amount_paid"), 2).alias("total_collected"),
        )
        .withColumn("total_outstanding",
                    F.round(F.col("total_emi_due") - F.col("total_collected"), 2))
        .withColumn("on_time_rate_percentage",
                    F.when(F.col("emis_due") > 0,
                           F.round(F.col("paid_on_time") / F.col("emis_due") * 100, 2)).otherwise(0))
        .withColumn("collection_efficiency_percentage",
                    F.when(F.col("total_emi_due") > 0,
                           F.round(F.col("total_collected") / F.col("total_emi_due") * 100, 2)).otherwise(0))
    )


# ---------- C. Overdue Aging ----------
@dp.materialized_view(name="gold_overdue_aging")
def gold_overdue_aging():
    repayments = spark.read.table("silver_repayments")
    loans = spark.read.table("silver_loans")
    customers = spark.read.table("silver_customers")

    unpaid = (
        repayments
        .filter(F.col("repayment_status").isin("OVERDUE", "PARTIAL"))
        .withColumn("outstanding_amount",
                    F.round(F.col("emi_amount") - F.col("amount_paid"), 2))
    )

    # one row per loan: overdue amount and days past due of the oldest unpaid EMI
    loan_level = (
        unpaid.groupBy("loan_id")
        .agg(
            F.count("repayment_id").alias("overdue_emis"),
            F.round(F.sum("outstanding_amount"), 2).alias("overdue_amount"),
            F.min("due_date").alias("oldest_due_date"),
        )
        .withColumn("days_past_due",
                    F.datediff(F.lit(REPORT_DATE).cast("date"), F.col("oldest_due_date")))
        .withColumn("aging_bucket",
                    F.when(F.col("days_past_due") <= 30, "DPD_0_30")
                     .when(F.col("days_past_due") <= 60, "DPD_31_60")
                     .when(F.col("days_past_due") <= 90, "DPD_61_90")
                     .otherwise("DPD_90_PLUS"))
    )

    df = (
        loan_level
        .join(loans.select("loan_id", "customer_id", "branch_id", "branch_name", "loan_type"),
              on="loan_id", how="left")
        .join(customers.select("customer_id", "credit_score"),
              on="customer_id", how="left")
        .withColumn("branch_id", F.coalesce(F.col("branch_id"), F.lit("UNKNOWN")))
        .withColumn("branch_name", F.coalesce(F.col("branch_name"), F.lit("Unknown")))
        .withColumn("loan_type", F.coalesce(F.col("loan_type"), F.lit("UNKNOWN")))
        .withColumn("credit_band",
                    F.when(F.col("credit_score").isNull(), "UNKNOWN")
                     .when(F.col("credit_score") < 600, "LOW")
                     .when(F.col("credit_score") < 700, "MEDIUM")
                     .otherwise("HIGH"))
    )

    return (
        df.groupBy("branch_id", "branch_name", "loan_type", "credit_band", "aging_bucket")
        .agg(
            F.count("loan_id").alias("overdue_loans"),
            F.sum("overdue_emis").alias("overdue_emis"),
            F.round(F.sum("overdue_amount"), 2).alias("overdue_amount"),
        )
        .withColumn("report_date", F.lit(REPORT_DATE).cast("date"))
    )


# ---------- D. Collection Performance ----------
@dp.materialized_view(name="gold_collection_performance")
def gold_collection_performance():
    collections = spark.read.table("silver_collections")
    loans = spark.read.table("silver_loans")
    df = collections.join(
        loans.select("loan_id", "branch_id", "branch_name"),
        on="loan_id", how="left"
    )
    df = (
        df.withColumn("branch_id", F.coalesce(F.col("branch_id"), F.lit("UNKNOWN")))
          .withColumn("branch_name", F.coalesce(F.col("branch_name"), F.lit("Unknown")))
    )
    outcome = F.col("contact_outcome")
    return (
        df.groupBy("agent_id", "branch_id", "branch_name")
        .agg(
            F.count("collection_id").alias("total_contacts"),
            F.countDistinct("loan_id").alias("loans_contacted"),
            F.sum(F.when(outcome == "PAID", 1).otherwise(0)).alias("paid_outcomes"),
            F.sum(F.when(outcome == "PROMISE_TO_PAY", 1).otherwise(0)).alias("promise_to_pay_outcomes"),
            F.sum(F.when(outcome == "NO_RESPONSE", 1).otherwise(0)).alias("no_response_outcomes"),
            F.sum(F.when(outcome == "DISPUTE", 1).otherwise(0)).alias("dispute_outcomes"),
            F.sum(F.when(outcome == "WRONG_NUMBER", 1).otherwise(0)).alias("wrong_number_outcomes"),
        )
        .withColumn("resolution_rate_percentage",
                    F.when(F.col("total_contacts") > 0,
                           F.round(F.col("paid_outcomes") / F.col("total_contacts") * 100, 2)).otherwise(0))
        .withColumn("engagement_rate_percentage",
                    F.when(F.col("total_contacts") > 0,
                           F.round((F.col("paid_outcomes") + F.col("promise_to_pay_outcomes"))
                                   / F.col("total_contacts") * 100, 2)).otherwise(0))
    )
