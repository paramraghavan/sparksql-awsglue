"""Prepayment project, step 5. What happens in the next 12 months if rates move?"""
import duckdb
import joblib
import pandas as pd

model = joblib.load("prepay_model.joblib")
FEATURES = list(model.feature_names_in_)

# [today]
with duckdb.connect("prepay.duckdb", read_only=True) as db:
    today = db.sql("""
        SELECT loan_id, p.balance, l.credit_score, l.rate, m.market_rate,
               date_diff('month', l.start_month, p.month_end) AS loan_age,
               coalesce(r.months_could_save, 0) AS months_could_save
        FROM 'data/prepay_months.csv' p
        JOIN 'data/prepay_loans.csv' l USING (loan_id)
        JOIN 'data/market_rate.csv' m USING (month_end)
        LEFT JOIN (SELECT loan_id, max(months_could_save) AS months_could_save
                   FROM prepay_rows GROUP BY loan_id) r USING (loan_id)
        WHERE p.month_end = DATE '2025-12-31' AND p.paid_off = 0""").df()
# [/today]

# [whatif]
def next_year(change):
    """Walk 12 months ahead. Each month, a part of every loan is expected to leave."""
    t, still_open = today.copy(), 1.0
    t["saving"] = t.rate - (t.market_rate + change)
    for ahead in range(12):
        t["next_month"] = ahead + 1                          # January is 1
        t["months_could_save"] += t.saving > 0.75
        still_open = still_open * (1 - model.predict_proba(t[FEATURES])[:, 1])
        t["loan_age"] += 1
    return {"rates_move_by": change,
            "loans_that_could_save": f"{(t.saving > 0.75).mean():.0%}",
            "loans_paid_off": round((1 - still_open).sum()),
            "percent_of_dollars": round(100 * ((1 - still_open) * t.balance).sum() / t.balance.sum(), 1)}

print(f"{len(today):,} open loans, ${today.balance.sum() / 1e9:.1f} billion")
print(pd.DataFrame([next_year(c) for c in (1.0, 0.0, -1.0, -2.0)]).to_string(index=False))
# [/whatif]
