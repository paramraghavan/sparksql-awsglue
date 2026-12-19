"""Mortgage lab, step 4b. See what a leak looks like."""
import duckdb
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score

with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    rows = db.sql("""SELECT t.*, l.hardship_flag       -- today's value, not the value back then
                     FROM training_rows t JOIN loans l USING (loan_id)
                     ORDER BY as_of, loan_id""").df()

train = rows[rows.as_of <= "2024-06-05"]
test = rows[(rows.as_of >= "2025-01-05") & (rows.as_of <= "2025-03-05")]
honest = ["days_late_now", "times_late_12m", "credit_score", "dti", "current_ltv"]

for name, columns in {"without the leak": honest,
                      "with the leak": honest + ["hardship_flag"]}.items():
    model = HistGradientBoostingClassifier(max_iter=100, learning_rate=0.05, random_state=0)
    model.fit(train[columns], train.went_60_late)
    score = model.predict_proba(test[columns])[:, 1]
    print(f"{name:18} average precision {average_precision_score(test.went_60_late, score):.3f}")
