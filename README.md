# Loan Portfolio & Repayment Risk Analytics (Databricks)

An end-to-end data engineering project on **Databricks**: four raw CSV files from a retail bank are ingested, cleaned, validated and turned into loan-risk analytics, orchestrated with a Workflow and delivered through an AI/BI Dashboard.

**Stack:** Databricks · PySpark · Delta Lake · Lakeflow Spark Declarative Pipelines · Auto Loader · Medallion Architecture · Databricks Workflows · AI/BI Dashboard

---

## Business problem

A bank lends through three branches (Hyderabad, Kolkata, Ahmedabad) across home, personal, auto, education and business loans. Customer, loan, EMI repayment and collection data sit in separate files with data-quality problems, so risk managers cannot easily answer:

- Which loans are overdue, for how long, and how much money is stuck in each aging bucket?
- Which branches and loan types carry the most overdue amount?
- Do collection follow-ups actually lead to payments, and which agents perform best?

## Architecture

```mermaid
flowchart LR
    A[4 CSV files<br/>UC Volume: landing] --> B[Bronze<br/>raw, as strings<br/>Auto Loader]
    B --> C[Silver validated<br/>clean + validate]
    C --> D[Silver valid]
    C --> E[Silver rejected<br/>with reason codes]
    D --> F[Gold<br/>4 analytics tables]
    F --> G[AI/BI Dashboard]
    H[Databricks Workflow] -. runs .-> I[Lakeflow pipeline]
    I -. then .-> J[Validation notebook]
```

| Layer | Tables | What happens |
|---|---|---|
| **Bronze** (4) | `bronze_customers`, `bronze_loans`, `bronze_repayments`, `bronze_collections` | Raw ingestion with Auto Loader, every column kept as a string, adds `ingestion_timestamp` and `source_file_name`. Streaming tables. |
| **Silver** (12) | `silver_<x>_validated`, `silver_<x>`, `silver_<x>_rejected` | Trim and standardise text, safe date/number casts, rule-based validation. Valid and rejected records are split from one validated staging table, so the logic is written once. Materialized views. |
| **Gold** (4) | `gold_portfolio_summary`, `gold_repayment_performance`, `gold_overdue_aging`, `gold_collection_performance` | Aggregated business metrics from valid Silver data only. Materialized views. |

## Data

Synthetic data (no real customer information), in [`data/`](data/):

| File | Rows | Description |
|---|---|---|
| `customers.csv` | 610 | Customer master |
| `loans.csv` | 685 | Loan accounts and terms |
| `repayments.csv` | 4,241 | Monthly EMI due and payment records |
| `collections.csv` | 507 | Collection follow-up contacts |

The files contain deliberate quality problems: duplicate IDs, missing values, invalid dates, inconsistent text casing (`Kolkata` / `KOLKATA`, `active` / `ACTIVE`), trailing spaces, amounts above the EMI, and repayment status that does not match dates and amounts.

## Data quality results

Every record is either valid or rejected, with all failed rules listed in `validation_reason` (for example `DUPLICATE_LOAN_ID; INVALID_INTEREST_RATE`).

| Source | Bronze | Valid | Rejected |
|---|---:|---:|---:|
| customers | 610 | 568 | 42 |
| loans | 685 | 640 | 45 |
| repayments | 4,241 | 4,162 | 79 |
| collections | 507 | 479 | 28 |

Valid + rejected equals Bronze for every source (full reconciliation).

## Key metrics (report date: 30 June 2026)

| Measure | Value |
|---|---|
| Valid loans | 640 (601 active, 13 closed, 26 defaulted) |
| Total disbursed | ₹827,555,000 |
| EMIs due | 4,162 |
| On-time rate | 73.62% |
| Collection efficiency | 86.59% |
| Outstanding amount | ₹18,093,456.01 |
| Overdue loans | 254 |
| Overdue 90+ days | ₹13,849,983.58 (about 76.6% of overdue amount) |
| Collection resolution rate | 23.38% |

**Insights**
- Kolkata carries the highest outstanding amount, driven mainly by business loans.
- Business and personal loans account for most of the outstanding amount.
- Most overdue money is in the 90+ days bucket, so the problem is old, unresolved arrears rather than new delinquency.
- Collection agents differ widely in resolution rate.

## Dashboard

**Page 1: Portfolio Overview**
![Portfolio Overview](docs/images/dashboard_1_portfolio_overview.png)

**Page 2: Repayment Performance**
![Repayment Performance](docs/images/dashboard_2_repayment_performance.png)

**Page 3: Overdue Risk and Collections**
![Overdue Risk and Collections](docs/images/dashboard_3_overdue_risk_collections.png)

## Repository structure

```
.
├── data/                       # 4 synthetic source CSV files
├── pipeline/transformations/
│   ├── bronze.py               # raw ingestion (Auto Loader)
│   ├── silver.py               # cleaning + validation, valid/rejected split
│   └── gold.py                 # analytics tables
├── notebooks/
│   └── banking_validation.py   # post-pipeline row-count check (Workflow task 2)
├── sql/
│   ├── 00_setup.sql            # catalog, schemas, volume
│   ├── validation_queries.sql  # reconciliation + rejection reasons
│   └── dashboard_datasets.sql  # dashboard dataset queries
└── docs/images/                # dashboard screenshots
```

## How to run

1. **Setup:** run [`sql/00_setup.sql`](sql/00_setup.sql) in Databricks to create the `banking` catalog, schemas and the `landing` volume.
2. **Upload data:** upload the four CSV files from `data/` to `/Volumes/banking/banking_schema/landing/`.
3. **Create the pipeline:** Jobs & Pipelines → Create → ETL pipeline. Set default catalog `banking`, schema `default`, language Python, and add `bronze.py`, `silver.py`, `gold.py` as source files. Run it.
4. **Create the Workflow** `banking_analytics_workflow`:
   - Task 1 `run_pipeline`: type ETL Pipeline, select the pipeline.
   - Task 2 `validate_data`: type Notebook, `notebooks/banking_validation.py`, depends on `run_pipeline`.
   - Keep the validation notebook **outside** the pipeline's `transformations` folder, otherwise the pipeline treats it as a source file.
5. **Build the dashboard:** create datasets from [`sql/dashboard_datasets.sql`](sql/dashboard_datasets.sql) and add the three pages shown above.
6. **Verify:** run [`sql/validation_queries.sql`](sql/validation_queries.sql) and compare with the tables above.

Built and tested on **Databricks Free Edition** (serverless).

## Design decisions

- **Bronze keeps everything as strings** so no source value is lost or silently changed. Type conversion happens in Silver with `try_cast` / `try_to_timestamp`, so a bad value becomes null and is rejected instead of crashing the pipeline.
- **One validated staging table per source**, then valid and rejected are filtered from it. The rules are written once and the two outputs can never disagree.
- **All failed rules are recorded**, not just the first, so rejected records can be fixed in one pass.
- **Duplicate keys reject every occurrence** (window count), because there is no safe way to know which copy is correct.
- **Dashboard KPIs are ratios of sums**, for example `SUM(paid_on_time) / SUM(emis_due)`, never the average of per-group percentages, which would give wrong totals.

## Assumptions and limitations

- Dates are expected as `yyyy-MM-dd`.
- The report date for aging is fixed at 30 June 2026 (last day in the data).
- Days past due is measured from the oldest unpaid EMI of each loan.
- Overdue amount = full amount of `OVERDUE` EMIs plus the unpaid part of `PARTIAL` EMIs.
- `loan_status` is used as supplied and is not recalculated from repayments.
- The data has no outstanding principal, so risk is measured with overdue EMI amounts. Portfolio-at-risk ratios would need a principal balance.
- Silver does not check that a `loan_id` or `customer_id` exists in its parent table. Gold uses left joins, so EMIs of rejected loans appear as branch/loan type **Unknown** (about ₹886K outstanding), and missing customers get credit band `UNKNOWN`. Fixing the rejected loan records would assign them to a branch.
- Files are appended to the landing volume. Replacing existing files would need a different ingestion/refresh strategy.

## Possible extensions

- Add referential-integrity checks in Silver (loan to customer, repayment to loan).
- Add Databricks expectations (`@dp.expect`) for quality metrics in the pipeline UI.
- Compute portfolio-at-risk (PAR) once a principal balance is available.
- Schedule the Workflow and add the dashboard refresh as a third task.

## Note on data

The data is synthetic and provided for learning purposes.
