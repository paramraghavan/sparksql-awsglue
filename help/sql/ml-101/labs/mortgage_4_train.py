"""Mortgage lab, step 4. Train two models and compare them with a simple rule."""
import json
import duckdb
import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

NUMBERS = ["days_late_now", "worst_12m", "times_late_12m", "months_since_late",
           "credit_score", "dti", "rate", "current_ltv", "loan_age"]
WORDS = ["channel"]
LABEL = "went_60_late"

# [split]
with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    rows = db.sql("SELECT * FROM training_rows ORDER BY as_of, loan_id").df()

# Old months to learn from, a gap of six months, then newer months to test on.
# The gap matters: a label from June 2024 uses payments up to December 2024.
train = rows[rows.as_of <= "2024-06-05"]
test = rows[(rows.as_of >= "2025-01-05") & (rows.as_of <= "2025-03-05")]
# [/split]

# [models]
def prepare():
    return ColumnTransformer([
        ("numbers", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), NUMBERS),
        ("words", OneHotEncoder(handle_unknown="ignore"), WORDS),
    ])

models = {
    "logistic": make_pipeline(prepare(), LogisticRegression(max_iter=1000)),
    "boosted trees": make_pipeline(prepare(), HistGradientBoostingClassifier(
        max_iter=150, learning_rate=0.05, max_leaf_nodes=15, random_state=0)),
}
# [/models]

# [measure]
def report(name, score):
    """The team can call 5% of the loans. How many of the real problems are in that 5%?"""
    picked = test.assign(score=score).nlargest(int(len(test) * 0.05), "score")
    return {"model": name,
            "precision_top5": round(picked[LABEL].mean(), 3),
            "recall_top5": round(picked[LABEL].sum() / test[LABEL].sum(), 3),
            "average_precision": round(average_precision_score(test[LABEL], score), 3),
            "roc_auc": round(roc_auc_score(test[LABEL], score), 3)}

rule = (test.days_late_now * 100 + test.times_late_12m * 10
        + (850 - test.credit_score.fillna(700)) / 100)
results = [report("rule: late now, then often late", rule)]
for name, model in models.items():
    model.fit(train[NUMBERS + WORDS], train[LABEL])
    results.append(report(name, model.predict_proba(test[NUMBERS + WORDS])[:, 1]))
print(f"train {len(train):,} rows, test {len(test):,} rows, {test[LABEL].mean():.1%} yes")
print(pd.DataFrame(results).to_string(index=False))
# [/measure]

# [save]
VERSION = "2025-10-01"                       # name it after the day you trained it
joblib.dump(models["logistic"], f"model_{VERSION}.joblib")
card = {"version": VERSION, "algorithm": "logistic regression",
        "predicts": "60+ days late within 6 months",
        "features": NUMBERS + WORDS,
        "trained_on": [str(train.as_of.min().date()), str(train.as_of.max().date())],
        "test_result": results[1]}
with open(f"model_{VERSION}.json", "w") as f:
    json.dump(card, f, indent=2)
train[NUMBERS + WORDS].to_parquet("training_sample.parquet")      # for monitoring later
# [/save]
