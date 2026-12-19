-- Prepayment project, step 2. One row for each loan and month it is still open.
-- The features are known at the end of the month. The label is about the NEXT month.

-- [features]
CREATE OR REPLACE TABLE prepay_rows AS
WITH open_months AS (
  SELECT p.loan_id, p.month_end, p.balance,
         l.credit_score, l.rate,
         l.rate - m.market_rate AS saving, -- what a new loan would save
         date_diff('month', l.start_month, p.month_end) AS loan_age,
         month(p.month_end + INTERVAL 1 MONTH) AS next_month,
         lead(p.paid_off) OVER (PARTITION BY p.loan_id
                                ORDER BY p.month_end) AS paid_off_next_month
  FROM 'data/prepay_months.csv' p
  JOIN 'data/prepay_loans.csv' l USING (loan_id)
  JOIN 'data/market_rate.csv' m USING (month_end)
)
SELECT *,
       count(*) FILTER (saving > 0.75)
         OVER (PARTITION BY loan_id ORDER BY month_end) AS months_could_save
FROM open_months
QUALIFY paid_off_next_month IS NOT NULL; -- the next month is known
-- [/features]
