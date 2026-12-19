"""Quick notes: the NumPy, pandas, and scikit-learn calls you use most.
Uses learn_loans.csv. Run it:  python quick_notes.py"""
import numpy as np
import pandas as pd

print("=== numpy")
# [numpy]
scores = np.array([683, 764, np.nan, 580])
print(scores.mean(), np.nanmean(scores).round(1))        # a gap spoils the normal mean
print(np.where(scores < 650, "low", "ok"))               # if / else for every value
print(np.select([np.isnan(scores), scores < 650],
                ["unknown", "low"], default="ok"))
print(np.clip(scores, 600, 750))                         # cut off very low and very high values
print(np.argsort(-scores)[:2])                           # positions of the two highest
rng = np.random.default_rng(0)                           # a fixed seed: same numbers every run
print(rng.integers(1, 7, size=5))                        # five dice
# [/numpy]

print("=== pandas")
# [pandas]
loans = pd.read_csv("learn_loans.csv", parse_dates=["start_month"])
print(loans.shape)                                       # rows, columns
print(loans.isna().sum().loc[lambda s: s > 0])           # which columns have gaps?

late = loans.loc[(loans.year == 2024) & (loans.days_late_now > 0),
                 ["loan_id", "dti", "channel"]]
print(late.head(2))

print(loans.assign(start_year=loans.start_month.dt.year)
           .groupby(["start_year", "channel"])
           .agg(loans=("loan_id", "nunique"), avg_rate=("rate", "mean"))
           .round(2)
           .head(4))
# [/pandas]

print("=== join")
# [join]
teams = pd.DataFrame({"channel": ["branch", "broker"], "team": ["North", "South"]})
joined = loans.merge(teams, on="channel", how="left", validate="many_to_one")
assert len(joined) == len(loans)                         # a left join must not add rows
joined["previous_days_late"] = (joined.sort_values("year")
                                      .groupby("loan_id").days_late_now.shift(1))     # SQL: lag()
print(joined.loc[joined.loan_id == 1, ["year", "loan_id", "team", "previous_days_late"]])
# [/join]

print("=== line or logistic")
# [line]
from sklearn.linear_model import LinearRegression, LogisticRegression

train, test = loans[loans.year == 2024], loans[loans.year == 2025]
facts = ["days_late_now", "times_late_12m"]
x_train, x_test = train[facts], test[facts]

line = LinearRegression().fit(x_train, train.went_60_late).predict(x_test)
chance = LogisticRegression().fit(x_train, train.went_60_late).predict_proba(x_test)[:, 1]
print(f"LinearRegression    from {line.min():.2f} to {line.max():.2f}")
print(f"LogisticRegression  from {chance.min():.2f} to {chance.max():.2f}")
# [/line]

print("=== models for a number")
# [number]
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

def table(t):
    months = (t.start_month.dt.year - 2022) * 12 + t.start_month.dt.month
    return t[["credit_score", "dti", "ltv"]].assign(month_number=months)

new = test[~test.loan_id.isin(train.loan_id)]            # only loans it has never seen
ready = lambda model: make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), model)
models = {
    "DummyRegressor (average)": DummyRegressor(),
    "LinearRegression": ready(LinearRegression()),
    "Ridge": ready(Ridge()),
    "RandomForestRegressor": RandomForestRegressor(200, min_samples_leaf=10, random_state=0),
    "HistGradientBoostingRegressor": HistGradientBoostingRegressor(random_state=0),
}
for name, model in models.items():
    guess = model.fit(table(train), train.rate).predict(table(new))
    print(f"{name:30} wrong by {mean_absolute_error(new.rate, guess):.2f} points")
# [/number]

print("=== traps")
# [traps]
two = pd.Series([1, 3])
print("std:", np.std([1, 3]), "in NumPy,", round(two.std(), 2), "in pandas")
gaps = pd.DataFrame({"team": ["A", None, "A"], "n": [1, 2, 3]})
print("rows counted:", gaps.groupby("team").size().sum(),
      "or", gaps.groupby("team", dropna=False).size().sum())
print("np.nan == np.nan is", np.nan == np.nan)
a = np.array([1, 2, 3])
part = a[:2]                                             # a view, not a copy
part[0] = 99
print("a is now", a)
# [/traps]
