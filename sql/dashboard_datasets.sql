-- Datasets used by the AI/BI dashboard "Loan Risk Analytics"

-- portfolio
SELECT * FROM banking.default.gold_portfolio_summary;

-- repayment
SELECT * FROM banking.default.gold_repayment_performance;

-- overdue
SELECT * FROM banking.default.gold_overdue_aging;

-- collections
SELECT * FROM banking.default.gold_collection_performance;

-- repay_kpi (ratios of sums, not averages of percentage columns)
SELECT
  SUM(emis_due) AS emis_due,
  ROUND(SUM(paid_on_time)/SUM(emis_due)*100, 2)           AS on_time_rate,
  ROUND(SUM(total_collected)/SUM(total_emi_due)*100, 2)   AS collection_efficiency,
  ROUND(SUM(total_outstanding), 2)                        AS outstanding
FROM banking.default.gold_repayment_performance;

-- overdue_kpi
SELECT
  SUM(overdue_loans)                                                           AS overdue_loans,
  ROUND(SUM(overdue_amount), 2)                                                AS overdue_amount,
  ROUND(SUM(CASE WHEN aging_bucket = 'DPD_90_PLUS' THEN overdue_amount END),2) AS overdue_90_plus
FROM banking.default.gold_overdue_aging;

-- collection_kpi
SELECT ROUND(SUM(paid_outcomes)/SUM(total_contacts)*100, 2) AS resolution_rate
FROM banking.default.gold_collection_performance;
