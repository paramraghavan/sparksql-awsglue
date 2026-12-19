"""Mortgage lab, step 5. Score every open loan, with reasons, and save the result.
Run: python mortgage_5_score.py 2026-01-05"""
import json
import sys
import duckdb
import joblib
import numpy as np
import pandas as pd

AS_OF = sys.argv[1] if len(sys.argv) > 1 else "2026-01-05"
VERSION = "2025-10-01"
model = joblib.load(f"model_{VERSION}.joblib")
with open(f"model_{VERSION}.json") as f:
    features = json.load(f)["features"]

# [score]
with duckdb.connect("mortgage.duckdb") as db:
    loans = db.execute("SELECT * FROM loan_features WHERE as_of = ? ORDER BY loan_id",
                       [AS_OF]).df()
    if loans.empty:
        sys.exit(f"No features for {AS_OF}. Run mortgage_prepare.py first.")
    scores = loans[["as_of", "loan_id"]].copy()
    scores["score"] = model.predict_proba(loans[features])[:, 1].round(4)
    scores["model_version"] = VERSION

    # [reasons]
    # How much did each feature push this loan's score up?
    steps, logistic = model[:-1], model[-1]
    push = steps.transform(loans[features]) * logistic.coef_[0]
    names = np.array([n.split("__")[1] for n in steps.get_feature_names_out()])
    order = np.argsort(-push, axis=1)
    scores["reason_1"], scores["reason_2"] = names[order[:, 0]], names[order[:, 1]]
    # [/reasons]

    # Safe to run twice: replace this date and version, or change nothing
    db.execute("""CREATE TABLE IF NOT EXISTS loan_scores (as_of DATE, loan_id BIGINT,
                  score DOUBLE, model_version VARCHAR, reason_1 VARCHAR, reason_2 VARCHAR)""")
    db.execute("BEGIN")
    db.execute("DELETE FROM loan_scores WHERE as_of = ? AND model_version = ?", [AS_OF, VERSION])
    db.execute("INSERT INTO loan_scores BY NAME SELECT * FROM scores")
    db.execute("COMMIT")
    total = db.execute("SELECT count(*) FROM loan_scores WHERE as_of = ?", [AS_OF]).fetchone()[0]
# [/score]
print(f"{total:,} scores saved for {AS_OF}")
print(scores.nlargest(5, "score").drop(columns=["as_of", "model_version"]).to_string(index=False))
