"""Go deeper: tune settings, draw the line by cost, and see which features matter.
Uses the loans from the lessons. Run it:  python deeper_3_choose_and_explain.py"""
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LinearRegression, LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

label = "went_60_late"
loans = pd.read_csv("learn_loans.csv", parse_dates=["start_month"])
loans["is_broker"] = (loans.channel == "broker").astype(int)
features = ["credit_score", "dti", "ltv", "rate", "days_late_now", "is_broker", "times_late_12m"]
train, test = loans[loans.year == 2024].copy(), loans[loans.year == 2025].copy()
model = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression())
model.fit(train[features], train[label])

print("=== a fair random split")
# [stratify]
from sklearn.model_selection import train_test_split

one_year = loans[loans.year == 2024]
learn, check = train_test_split(one_year, test_size=0.25, random_state=0,
                                stratify=one_year[label])
print(f"yes in learn {learn[label].mean():.2%}, yes in check {check[label].mean():.2%}")
# [/stratify]

print("=== tune several settings")
# [tune]
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.model_selection import RandomizedSearchCV, cross_val_score

trees = HistGradientBoostingClassifier(random_state=0)
search = RandomizedSearchCV(trees, {
    "learning_rate": [0.02, 0.05, 0.1],
    "max_iter": [50, 100, 200],                 # how many trees
    "max_leaf_nodes": [4, 8, 16, 31],           # how large each tree is
    "min_samples_leaf": [20, 50, 100],
}, n_iter=20, cv=5, scoring="roc_auc", random_state=0,
    n_jobs=-1)                                  # -1: use all cores
search.fit(train[features], train[label])       # training loans only

def average_auc(m):
    return cross_val_score(m, train[features], train[label],
                           cv=5, scoring="roc_auc", n_jobs=-1).mean()

print(f"trees, no tuning     {average_auc(trees):.3f}")
print(f"trees, best of 20    {search.best_score_:.3f}")
print(f"logistic regression  {average_auc(model):.3f}")
print(search.best_params_)
# [/tune]

print("=== draw the line by cost")
# [cost]
from sklearn.model_selection import cross_val_predict

CALL, SAVED = 20, 400        # dollars: one call, and helping in time

def value(really, chance, line):
    called = chance >= line
    return int(SAVED * really[called].sum() - CALL * called.sum())

# each training loan gets its chance from a model that has not seen it
practice = cross_val_predict(model, train[features], train[label],
                             cv=5, method="predict_proba")[:, 1]
lines = [0.02, 0.03, 0.05, 0.08, 0.10, 0.20, 0.50]
for line in lines:
    calls = (practice >= line).sum()
    print(f"call above {line:.2f}: {calls:5} calls,"
          f" value ${value(train[label], practice, line):7,}")
best = max(lines, key=lambda line: value(train[label], practice, line))
chance = model.predict_proba(test[features])[:, 1]
print(f"best line in training: {best}")
print(f"new loans, line {best}: ${value(test[label], chance, best):,}")
print(f"new loans, line 0.5:  ${value(test[label], chance, 0.5):,}")
# [/cost]

print("=== class_weight")
# [balanced]
balanced = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                         LogisticRegression(class_weight="balanced"))
balanced.fit(train[features], train[label])
for name, m in {"normal": model, "balanced": balanced}.items():
    chance = m.predict_proba(test[features])[:, 1]
    found = test.assign(chance=chance).nlargest(400, "chance")[label].sum()
    print(f"{name:9} AUC {roc_auc_score(test[label], chance):.3f}"
          f"  found in 400 calls: {found}"
          f"  average chance {chance.mean():.1%}")
print(f"really late: {test[label].mean():.1%}")
# [/balanced]

print("=== which features matter")
# [matter]
from sklearn.inspection import permutation_importance

drop = permutation_importance(model, test[features], test[label], scoring="roc_auc",
                              n_repeats=20, random_state=0)
print(pd.Series(drop.importances_mean, index=features).sort_values(ascending=False).round(3))
# [/matter]

print("=== three ways to measure a number")
# [errors]
from sklearn.metrics import mean_absolute_error, r2_score, root_mean_squared_error

for table in (train, test):
    table["month_number"] = (table.start_month.dt.year - 2022) * 12 + table.start_month.dt.month
    table["score_filled"] = table.credit_score.fillna(700)
new_loans = test[~test.loan_id.isin(train.loan_id)]
inputs = ["score_filled", "month_number"]
guess = LinearRegression().fit(train[inputs], train.rate).predict(new_loans[inputs])

def measure(name, guess):
    print(f"{name:16} MAE {mean_absolute_error(new_loans.rate, guess):.2f}"
          f"   RMSE {root_mean_squared_error(new_loans.rate, guess):.2f}"
          f"   R² {r2_score(new_loans.rate, guess):.2f}")

measure("the model", guess)
worse = guess.copy()
worse[:20] += 5                                 # 20 of the guesses are 5 points too high
measure("20 big mistakes", worse)
# [/errors]

print("=== how many groups")
# [groups]
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score

facts = ["credit_score", "dti", "ltv", "rate"]
ready = make_pipeline(SimpleImputer(strategy="median"), StandardScaler()).fit_transform(train[facts])
for k in range(2, 7):
    groups = KMeans(k, n_init=10, random_state=0).fit_predict(ready)
    print(k, "groups:", round(silhouette_score(ready, groups), 2))
# [/groups]
