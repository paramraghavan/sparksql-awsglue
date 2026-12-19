"""Prepayment project, step 3. Compare a simple table with two models."""
import duckdb
import joblib
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

# [split]
FEATURES = ["saving", "loan_age", "balance", "credit_score", "months_could_save", "next_month"]
LABEL = "paid_off_next_month"

with duckdb.connect("prepay.duckdb") as db:
    db.execute(open("prepay_2_features.sql").read())
    rows = db.sql("SELECT * FROM prepay_rows ORDER BY month_end, loan_id").df()

train = rows[rows.month_end < "2024-01-01"]
test = rows[rows.month_end >= "2024-02-01"].copy()          # one month of gap, as long as the label
print(f"train {len(train):,} rows, test {len(test):,} rows")
print(f"paid off each month: train {train[LABEL].mean():.2%}, test {test[LABEL].mean():.2%}")
# [/split]

# [models]
# Baseline: a table of averages, by saving and by age of the loan. Many teams start like this.
def cell(t):
    return [pd.cut(t.saving, [-9, -1, 0, .5, 1, 1.5, 9], labels=False).rename("s"),
            pd.cut(t.loan_age, [-1, 6, 12, 24, 999], labels=False).rename("a")]

table = train.groupby(cell(train))[LABEL].mean().rename("chance")
test["simple table"] = pd.concat(cell(test), axis=1).join(table, on=["s", "a"]).chance
test["simple table"] = test["simple table"].fillna(train[LABEL].mean())       # an empty cell

logistic = make_pipeline(StandardScaler(), LogisticRegression())

# A rule from people who know loans: more saving can never mean a LOWER chance.
direction = [1 if f == "saving" else 0 for f in FEATURES]
trees = HistGradientBoostingClassifier(
    max_iter=200, learning_rate=0.05, max_leaf_nodes=12, min_samples_leaf=300,
    monotonic_cst=direction, random_state=0)
for name, model in {"logistic": logistic, "boosted trees": trees}.items():
    test[name] = model.fit(train[FEATURES], train[LABEL]).predict_proba(test[FEATURES])[:, 1]
# [/models]

# [compare]
names = ["simple table", "logistic", "boosted trees"]
by_month = test.groupby("month_end")[names + [LABEL]].sum()
print(pd.DataFrame([{
    "model": n,
    "AUC": round(roc_auc_score(test[LABEL], test[n]), 3),
    "expected": round(test[n].sum()),
    "really": int(test[LABEL].sum()),
    "wrong_per_month": f"{(by_month[n] - by_month[LABEL]).abs().sum() / by_month[LABEL].sum():.0%}",
} for n in names]).to_string(index=False))
# [/compare]

# [curve]
groups = ["-1 or less", "-1 to 0", "0 to 0.5", "0.5 to 1", "1 to 1.5", "over 1.5"]
test["saving_group"] = pd.cut(test.saving, [-9, -1, 0, .5, 1, 1.5, 9], labels=groups)
curve = test.groupby("saving_group", observed=True)[[LABEL, "logistic", "boosted trees"]].mean()
print((curve * 100).round(2).rename(columns={LABEL: "really"}).to_string())
# [/curve]
joblib.dump(trees, "prepay_model.joblib")
test.to_parquet("prepay_test.parquet")
