-- Mortgage lab, step 2. Load the files as received, clean them, then check them.

-- [load]
CREATE OR REPLACE TABLE raw_loans AS
SELECT * FROM read_csv('data/loans.csv');

CREATE OR REPLACE TABLE raw_payments AS
SELECT * FROM read_csv('data/payments.csv');
-- [/load]

-- [clean]
CREATE OR REPLACE TABLE loans AS
SELECT * REPLACE (CASE WHEN dti BETWEEN 0 AND 100 THEN dti END AS dti)
FROM raw_loans;

-- One row for each loan and month. Keep the first one received.
CREATE OR REPLACE TABLE payments AS
SELECT *
FROM raw_payments
QUALIFY row_number() OVER (PARTITION BY loan_id, month_end
                           ORDER BY received_on) = 1;
-- [/clean]

-- [checks]
CREATE OR REPLACE TABLE checks AS
SELECT 'one row per loan and month' AS check_name,
       count(*) - count(DISTINCT (loan_id, month_end)) AS bad_rows,
       0 AS allowed
FROM payments
UNION ALL
SELECT 'every payment has a loan', count(*), 0
FROM payments p ANTI JOIN loans l USING (loan_id)
UNION ALL
SELECT 'balance is above zero', count(*), 0
FROM payments WHERE balance IS NULL OR balance <= 0
UNION ALL
SELECT 'credit score is missing', count(*), 600
FROM loans WHERE credit_score IS NULL
UNION ALL
SELECT 'newest month is complete',
       CASE WHEN max(month_end) >= DATE '2025-12-31' THEN 0 ELSE 1 END, 0
FROM payments;
-- [/checks]
