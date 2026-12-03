-- 1. Valid vs rejected counts per source
SELECT 'customers' AS tbl,
  (SELECT COUNT(*) FROM banking.default.silver_customers) AS valid,
  (SELECT COUNT(*) FROM banking.default.silver_customers_rejected) AS rejected
UNION ALL SELECT 'loans',
  (SELECT COUNT(*) FROM banking.default.silver_loans),
  (SELECT COUNT(*) FROM banking.default.silver_loans_rejected)
UNION ALL SELECT 'repayments',
  (SELECT COUNT(*) FROM banking.default.silver_repayments),
  (SELECT COUNT(*) FROM banking.default.silver_repayments_rejected)
UNION ALL SELECT 'collections',
  (SELECT COUNT(*) FROM banking.default.silver_collections),
  (SELECT COUNT(*) FROM banking.default.silver_collections_rejected);

-- 2. Why were records rejected?
SELECT validation_reason, COUNT(*) AS cnt
FROM banking.default.silver_loans_rejected
GROUP BY validation_reason ORDER BY cnt DESC;

SELECT validation_reason, COUNT(*) AS cnt
FROM banking.default.silver_repayments_rejected
GROUP BY validation_reason ORDER BY cnt DESC;

-- 3. Gold reconciliation
SELECT
  (SELECT SUM(total_loans) FROM banking.default.gold_portfolio_summary)                        AS loans,
  (SELECT ROUND(SUM(total_disbursed_amount),2) FROM banking.default.gold_portfolio_summary)    AS disbursed,
  (SELECT SUM(emis_due) FROM banking.default.gold_repayment_performance)                       AS emis_due,
  (SELECT ROUND(SUM(total_emi_due),2) FROM banking.default.gold_repayment_performance)         AS emi_amount,
  (SELECT ROUND(SUM(overdue_amount),2) FROM banking.default.gold_overdue_aging)                AS overdue_amt,
  (SELECT SUM(total_contacts) FROM banking.default.gold_collection_performance)                AS contacts;
