"""The as-of date, with one loan and six payments. Invented data. Run: python asof_small.py"""
import duckdb

QUERY = """
-- [query]
WITH payments(month_end, received_on, days_late) AS (VALUES
  (DATE '2024-03-31', DATE '2024-04-03',  0),
  (DATE '2024-04-30', DATE '2024-05-03', 30),
  (DATE '2024-05-31', DATE '2024-06-03', 30),
  (DATE '2024-06-30', DATE '2024-07-03',  0),
  (DATE '2024-07-31', DATE '2024-08-03', 30),
  (DATE '2024-08-31', DATE '2024-09-03', 60)
)
SELECT -- features: only what had arrived by 5 June
       count(*) FILTER (received_on <= DATE '2024-06-05' AND days_late > 0) AS times_late,
       -- label: only what happened after 5 June
       max((month_end > DATE '2024-06-05' AND days_late >= 60)::INT)        AS went_60_late,
       -- the mistake: a feature that uses every row
       count(*) FILTER (days_late > 0)                                      AS times_late_leak
FROM payments
-- [/query]
"""
print(duckdb.sql(QUERY).df().to_string(index=False))
