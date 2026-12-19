"""Prepayment project, step 4. How long does a loan live? A survival curve, in SQL."""
import duckdb

with duckdb.connect("prepay.duckdb", read_only=True) as db:
    # [naive]
    print(db.sql("""
        SELECT round(avg(loan_age) FILTER (paid_off_next_month = 1)) AS average_age_when_paid_off,
               round(100 * sum(paid_off_next_month) / count(DISTINCT loan_id)) AS percent_paid_off
        FROM prepay_rows""").df().to_string(index=False))
    # [/naive]
    # [survival]
    print(db.sql("""
        WITH risk AS ( -- of the loans that reached this age, how many left?
          SELECT loan_age, count(*) AS loans, avg(paid_off_next_month) AS chance
          FROM prepay_rows
          GROUP BY loan_age
        ),
        curve AS (
          SELECT loan_age + 1 AS months, loans,
                 exp(sum(ln(1 - chance)) OVER (ORDER BY loan_age)) AS still_open
          FROM risk
        )
        SELECT months, loans, round(100 * still_open) AS percent_still_open
        FROM curve
        WHERE months IN (12, 24, 36, 48, 60, 72, 84)
        ORDER BY months""").df().to_string(index=False))
    # [/survival]
