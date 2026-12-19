"""Makes learn_loans.csv, the small table for the 20 lessons. You already have the file,
so you only need this if you want to change it. Run mortgage_run_all.py first."""
import duckdb

with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    db.sql("""
        SELECT year(t.as_of) AS year, t.loan_id, t.credit_score::INT AS credit_score, t.dti,
               t.current_ltv AS ltv, t.rate, t.channel, l.start_month,
               t.days_late_now, t.times_late_12m, l.hardship_flag, t.went_60_late
        FROM training_rows t JOIN raw_loans l USING (loan_id)
        WHERE t.as_of IN (DATE '2024-01-05', DATE '2025-01-05')
        ORDER BY t.as_of, t.loan_id
    """).write_csv("learn_loans.csv")
