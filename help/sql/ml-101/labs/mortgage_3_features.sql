-- Mortgage lab, step 3. One row for each loan and as-of date.
-- Features look back from the as-of date. The label looks forward.

-- [asof]
CREATE OR REPLACE TABLE as_of_dates AS
SELECT unnest(generate_series(DATE '2023-01-05', DATE '2026-01-05',
                              INTERVAL 1 MONTH))::DATE AS as_of;
-- [/asof]

-- [features]
CREATE OR REPLACE TABLE loan_features AS
WITH known AS ( -- only what had arrived by that day
  SELECT d.as_of, p.*,
         row_number() OVER (PARTITION BY d.as_of, p.loan_id
                            ORDER BY p.month_end DESC) AS months_back
  FROM as_of_dates d
  JOIN payments p
    ON p.received_on <= d.as_of
   AND p.month_end > d.as_of - INTERVAL 12 MONTH
),
history AS (
  SELECT as_of, loan_id,
         max(month_end) AS last_month,
         max(days_past_due) FILTER (months_back = 1) AS days_late_now,
         max(days_past_due) AS worst_12m,
         count(*) FILTER (days_past_due > 0) AS times_late_12m,
         min(months_back) FILTER (days_past_due > 0) - 1 AS months_since_late,
         max(balance) FILTER (months_back = 1) AS balance
  FROM known
  GROUP BY as_of, loan_id
)
SELECT h.as_of, h.loan_id,
       h.days_late_now, h.worst_12m, h.times_late_12m,
       coalesce(h.months_since_late, 12) AS months_since_late,
       l.credit_score, l.dti, l.rate, l.channel,
       round(l.ltv * h.balance / l.amount, 1) AS current_ltv,
       date_diff('month', l.start_month, h.last_month) AS loan_age
FROM history h
JOIN loans l USING (loan_id)
WHERE h.days_late_now < 60 -- not already in trouble
  AND h.last_month > h.as_of - INTERVAL 1 MONTH; -- still open
-- [/features]

-- [label]
CREATE OR REPLACE TABLE training_rows AS
SELECT f.*,
       EXISTS (SELECT 1 FROM payments p
               WHERE p.loan_id = f.loan_id
                 AND p.month_end >  f.as_of
                 AND p.month_end <= f.as_of + INTERVAL 6 MONTH
                 AND p.days_past_due >= 60)::INT AS went_60_late
FROM loan_features f
WHERE f.as_of + INTERVAL 6 MONTH <= DATE '2026-01-05'; -- the six months are over
-- [/label]
