"""Mortgage lab, step 6. Is the model still right?"""
import json
import duckdb
import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score

VERSION = "2025-10-01"
model = joblib.load(f"model_{VERSION}.joblib")
with open(f"model_{VERSION}.json") as f:
    features = json.load(f)["features"]
then = pd.read_parquet("training_sample.parquet")
with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    now = db.sql("SELECT * FROM loan_features WHERE as_of = '2026-01-05'").df()
    finished = db.sql("SELECT * FROM training_rows ORDER BY as_of, loan_id").df()

# [psi]
def psi(then, now, groups=10):
    """Population stability index: how different are two lists of numbers?"""
    then, now = then.dropna(), now.dropna()
    values = np.unique(then)
    if len(values) <= 20:                     # few values: each one is its own group
        edges = np.append(values, np.inf)
    else:                                     # many values: ten groups of equal size
        edges = np.unique(np.quantile(then, np.linspace(0, 1, groups + 1)))
        edges[-1] = np.inf
    edges[0] = -np.inf
    a = np.clip(np.histogram(then, edges)[0] / len(then), 1e-4, None)
    b = np.clip(np.histogram(now, edges)[0] / len(now), 1e-4, None)
    return float(((b - a) * np.log(b / a)).sum())

numbers = [f for f in features if f != "channel"]
drift = pd.DataFrame({"feature": numbers, "psi": [round(psi(then[f], now[f]), 3) for f in numbers]})
drift["status"] = np.select([drift.psi >= .25, drift.psi >= .10], ["look now", "watch"], "ok")
print(drift.sort_values("psi", ascending=False).to_string(index=False))
# [/psi]

# [outcomes]
finished["score"] = model.predict_proba(finished[features])[:, 1]
recent = finished[finished.as_of >= "2025-01-05"]
by_month = recent.groupby("as_of").apply(lambda g: pd.Series({
    "expected": round(g.score.mean(), 4), "actual": round(g.went_60_late.mean(), 4),
    "roc_auc": round(roc_auc_score(g.went_60_late, g.score), 3)}))
by_month["actual_vs_expected"] = (by_month.actual / by_month.expected).round(2)
print(by_month.to_string())
# [/outcomes]
