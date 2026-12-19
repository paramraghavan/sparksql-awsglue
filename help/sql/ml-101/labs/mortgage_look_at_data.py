"""A first look at the sample home loans, with one query. Needs data/loans.csv and data/payments.csv."""
import duckdb

print(duckdb.sql("""
    WITH worst AS (
      SELECT loan_id, max(days_past_due) AS worst_days_late
      FROM 'data/payments.csv'
      GROUP BY loan_id
    )
    SELECT l.channel, count(*) AS loans,
           round(100 * avg((w.worst_days_late >= 60)::INT), 1) AS percent_60_late
    FROM 'data/loans.csv' l
    JOIN worst w USING (loan_id)
    GROUP BY l.channel
    ORDER BY l.channel
""").df().to_string(index=False))
