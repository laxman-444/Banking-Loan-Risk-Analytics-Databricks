"""Silver layer: standardisation + validation.

For every source this creates:
  silver_X_validated  - all records with record_status and validation_reason
  silver_X            - VALID records only
  silver_X_rejected   - REJECTED records with rejected_timestamp
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ---------- Helper functions ----------
def clean_text(df, columns):
    for c in columns:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df


def to_date_safe(df, column_name, date_format):
    return df.withColumn(
        column_name,
        F.expr(f"try_to_timestamp({column_name}, '{date_format}')").cast("date")
    )


def to_number_safe(df, column_name, data_type):
    return df.withColumn(
        column_name,
        F.expr(f"try_cast({column_name} AS {data_type})")
    )


def add_validation(df, rules):
    reasons = [
        F.when(~F.coalesce(cond, F.lit(False)), F.lit(reason))
        for cond, reason in rules
    ]
    return (
        df.withColumn("validation_reason", F.concat_ws("; ", *reasons))
          .withColumn(
              "record_status",
              F.when(F.col("validation_reason") == "", F.lit("VALID"))
               .otherwise(F.lit("REJECTED"))
          )
    )


def add_duplicate_rule(df, key_column):
    return df.withColumn(
        "duplicate_count",
        F.count("*").over(Window.partitionBy(key_column))
    )


def add_rejection_metadata(df):
    return df.withColumn("rejected_timestamp", F.current_timestamp())


def not_empty(c):
    return F.col(c).isNotNull() & (F.col(c) != "")


# ---------- 1. CUSTOMERS ----------
@dp.materialized_view(name="silver_customers_validated")
def silver_customers_validated():
    df = spark.read.table("bronze_customers")
    df = clean_text(df, ["customer_id", "customer_name", "gender", "city", "employment_type"])
    df = (df
          .withColumn("customer_name", F.initcap("customer_name"))
          .withColumn("gender", F.upper("gender"))
          .withColumn("city", F.initcap("city"))
          .withColumn("employment_type", F.upper("employment_type")))
    df = to_date_safe(df, "date_of_birth", "yyyy-MM-dd")
    df = to_date_safe(df, "registration_date", "yyyy-MM-dd")
    df = to_number_safe(df, "monthly_income", "double")
    df = to_number_safe(df, "credit_score", "int")
    df = add_duplicate_rule(df, "customer_id")
    rules = [
        (not_empty("customer_id"), "MISSING_CUSTOMER_ID"),
        (not_empty("customer_name"), "MISSING_CUSTOMER_NAME"),
        (F.col("gender").isin("MALE", "FEMALE", "OTHER"), "INVALID_GENDER"),
        (F.col("date_of_birth").isNotNull() & (F.col("date_of_birth") <= F.current_date()), "INVALID_DATE_OF_BIRTH"),
        (F.col("employment_type").isin("SALARIED", "SELF_EMPLOYED", "BUSINESS", "RETIRED"), "INVALID_EMPLOYMENT_TYPE"),
        (F.col("monthly_income").isNotNull() & (F.col("monthly_income") >= 0), "INVALID_MONTHLY_INCOME"),
        (F.col("credit_score").between(300, 900), "INVALID_CREDIT_SCORE"),
        (F.col("registration_date").isNotNull(), "INVALID_REGISTRATION_DATE"),
        (F.col("duplicate_count") == 1, "DUPLICATE_CUSTOMER_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_customers")
def silver_customers():
    return (spark.read.table("silver_customers_validated")
            .filter(F.col("record_status") == "VALID")
            .drop("record_status", "validation_reason", "duplicate_count"))


@dp.materialized_view(name="silver_customers_rejected")
def silver_customers_rejected():
    df = spark.read.table("silver_customers_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# ---------- 2. LOANS ----------
@dp.materialized_view(name="silver_loans_validated")
def silver_loans_validated():
    df = spark.read.table("bronze_loans")
    df = clean_text(df, ["loan_id", "customer_id", "branch_id", "branch_name", "loan_type", "loan_status"])
    df = (df
          .withColumn("branch_name", F.initcap("branch_name"))
          .withColumn("loan_type", F.upper("loan_type"))
          .withColumn("loan_status", F.upper("loan_status")))
    df = to_date_safe(df, "disbursement_date", "yyyy-MM-dd")
    for c in ["loan_amount", "interest_rate", "emi_amount"]:
        df = to_number_safe(df, c, "double")
    df = to_number_safe(df, "tenure_months", "int")
    df = add_duplicate_rule(df, "loan_id")
    rules = [
        (not_empty("loan_id"), "MISSING_LOAN_ID"),
        (not_empty("customer_id"), "MISSING_CUSTOMER_ID"),
        (not_empty("branch_id"), "MISSING_BRANCH_ID"),
        (F.col("loan_type").isin("HOME", "PERSONAL", "AUTO", "EDUCATION", "BUSINESS"), "INVALID_LOAN_TYPE"),
        (F.col("loan_amount").isNotNull() & (F.col("loan_amount") > 0), "INVALID_LOAN_AMOUNT"),
        (F.col("interest_rate").between(1, 40), "INVALID_INTEREST_RATE"),
        (F.col("tenure_months").isNotNull() & (F.col("tenure_months") > 0), "INVALID_TENURE"),
        (F.col("emi_amount").isNotNull() & (F.col("emi_amount") > 0), "INVALID_EMI_AMOUNT"),
        (F.col("disbursement_date").isNotNull(), "INVALID_DISBURSEMENT_DATE"),
        (F.col("loan_status").isin("ACTIVE", "CLOSED", "DEFAULTED"), "INVALID_LOAN_STATUS"),
        (F.col("duplicate_count") == 1, "DUPLICATE_LOAN_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_loans")
def silver_loans():
    return (spark.read.table("silver_loans_validated")
            .filter(F.col("record_status") == "VALID")
            .drop("record_status", "validation_reason", "duplicate_count"))


@dp.materialized_view(name="silver_loans_rejected")
def silver_loans_rejected():
    df = spark.read.table("silver_loans_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# ---------- 3. REPAYMENTS ----------
@dp.materialized_view(name="silver_repayments_validated")
def silver_repayments_validated():
    df = spark.read.table("bronze_repayments")
    df = clean_text(df, ["repayment_id", "loan_id", "payment_mode", "repayment_status"])
    df = (df
          .withColumn("payment_mode", F.upper("payment_mode"))
          .withColumn("repayment_status", F.upper("repayment_status")))
    df = to_date_safe(df, "due_date", "yyyy-MM-dd")
    df = to_date_safe(df, "payment_date", "yyyy-MM-dd")
    df = to_number_safe(df, "emi_number", "int")
    for c in ["emi_amount", "amount_paid"]:
        df = to_number_safe(df, c, "double")
    df = add_duplicate_rule(df, "repayment_id")
    status_ok = (
        ((F.col("repayment_status") == "PAID") & F.col("payment_date").isNotNull()
         & (F.col("payment_date") <= F.col("due_date")) & (F.col("amount_paid") == F.col("emi_amount")))
        | ((F.col("repayment_status") == "LATE") & F.col("payment_date").isNotNull()
           & (F.col("payment_date") > F.col("due_date")) & (F.col("amount_paid") == F.col("emi_amount")))
        | ((F.col("repayment_status") == "PARTIAL") & F.col("payment_date").isNotNull()
           & (F.col("amount_paid") > 0) & (F.col("amount_paid") < F.col("emi_amount")))
        | ((F.col("repayment_status") == "OVERDUE") & F.col("payment_date").isNull()
           & (F.col("amount_paid") == 0))
    )
    rules = [
        (not_empty("repayment_id"), "MISSING_REPAYMENT_ID"),
        (not_empty("loan_id"), "MISSING_LOAN_ID"),
        (F.col("emi_number").isNotNull() & (F.col("emi_number") > 0), "INVALID_EMI_NUMBER"),
        (F.col("due_date").isNotNull(), "INVALID_DUE_DATE"),
        (F.col("emi_amount").isNotNull() & (F.col("emi_amount") > 0), "INVALID_EMI_AMOUNT"),
        (F.col("amount_paid").isNotNull() & (F.col("amount_paid") >= 0), "INVALID_PAID_AMOUNT"),
        (F.col("amount_paid") <= F.col("emi_amount"), "AMOUNT_EXCEEDS_EMI"),
        (F.col("repayment_status").isin("PAID", "LATE", "PARTIAL", "OVERDUE"), "INVALID_REPAYMENT_STATUS"),
        (status_ok, "REPAYMENT_STATUS_MISMATCH"),
        (F.col("duplicate_count") == 1, "DUPLICATE_REPAYMENT_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_repayments")
def silver_repayments():
    return (spark.read.table("silver_repayments_validated")
            .filter(F.col("record_status") == "VALID")
            .drop("record_status", "validation_reason", "duplicate_count"))


@dp.materialized_view(name="silver_repayments_rejected")
def silver_repayments_rejected():
    df = spark.read.table("silver_repayments_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# ---------- 4. COLLECTIONS ----------
@dp.materialized_view(name="silver_collections_validated")
def silver_collections_validated():
    df = spark.read.table("bronze_collections")
    df = clean_text(df, ["collection_id", "loan_id", "contact_channel", "agent_id", "contact_outcome"])
    df = (df
          .withColumn("contact_channel", F.upper("contact_channel"))
          .withColumn("agent_id", F.upper("agent_id"))
          .withColumn("contact_outcome", F.upper("contact_outcome")))
    df = to_date_safe(df, "contact_date", "yyyy-MM-dd")
    df = add_duplicate_rule(df, "collection_id")
    rules = [
        (not_empty("collection_id"), "MISSING_COLLECTION_ID"),
        (not_empty("loan_id"), "MISSING_LOAN_ID"),
        (F.col("contact_date").isNotNull() & (F.col("contact_date") <= F.current_date()), "INVALID_CONTACT_DATE"),
        (F.col("contact_channel").isin("CALL", "SMS", "EMAIL", "VISIT"), "INVALID_CONTACT_CHANNEL"),
        (not_empty("agent_id"), "MISSING_AGENT_ID"),
        (F.col("contact_outcome").isin("PAID", "PROMISE_TO_PAY", "NO_RESPONSE", "DISPUTE", "WRONG_NUMBER"), "INVALID_CONTACT_OUTCOME"),
        (F.col("duplicate_count") == 1, "DUPLICATE_COLLECTION_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_collections")
def silver_collections():
    return (spark.read.table("silver_collections_validated")
            .filter(F.col("record_status") == "VALID")
            .drop("record_status", "validation_reason", "duplicate_count"))


@dp.materialized_view(name="silver_collections_rejected")
def silver_collections_rejected():
    df = spark.read.table("silver_collections_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)
