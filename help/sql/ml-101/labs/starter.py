"""A starter for your own yes-or-no question. Copy this file, and change the five parts marked CHANGE.

Our example: which 400 borrowers should the team phone, because their loan may go 60 days late?
It needs only learn_loans.csv. Run: python starter.py
"""
import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

# [table]
# CHANGE 1: your table, with one row for each thing and date
rows = pd.read_csv("learn_loans.csv")
KEY = "loan_id"
# [/table]

# [question]
# CHANGE 2: the answer (1 = yes, 0 = no), and the columns that were known BEFORE the answer
LABEL = "went_60_late"
NUMBERS = ["credit_score", "dti", "ltv", "rate", "days_late_now", "times_late_12m"]
WORDS = ["channel"]
# not hardship_flag: it was filled in later, so it knows the future
# [/question]

# [split]
# CHANGE 3: learn from older rows, test on newer ones
train = rows[rows.year == 2024]
test = rows[rows.year == 2025]
# [/split]

# [rule]
# CHANGE 4: what does the team do today, without a model? Here: late loans first
todays_rule = test.days_late_now * 100 + test.times_late_12m
# CHANGE 5: how many cases can the team handle?
CALLS = 400
# [/rule]

# From here on, you can leave everything as it is.

# [check]
assert set(rows[LABEL].unique()) == {0, 1}, "the label must be 0 or 1, without gaps"
assert not train.duplicated(KEY).any(), "the same thing appears twice in the training rows"
assert train[LABEL].sum() >= 100, "fewer than 100 yes cases: use a rule for now"
# [/check]

# [train]
def with_preparation(model):
    """Fill gaps, put numbers on one scale, turn words into 0 and 1. Then the model."""
    prepare = ColumnTransformer([
        ("numbers", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), NUMBERS),
        ("words", OneHotEncoder(handle_unknown="ignore"), WORDS)])
    return make_pipeline(prepare, model)

def found(score):
    """Take the cases with the highest score. How many of them were a real yes?"""
    return int(test.assign(score=score).nlargest(CALLS, "score")[LABEL].sum())

simple = with_preparation(LogisticRegression(max_iter=1000))
trees = with_preparation(HistGradientBoostingClassifier(
    max_iter=60, learning_rate=0.05, max_leaf_nodes=8, random_state=0))

print(f"{len(test):,} test rows, {test[LABEL].sum()} are a yes. We can handle {CALLS}.")
print("at random:    ", round(CALLS * test[LABEL].mean()))
print("today's rule: ", found(todays_rule))
for name, model in {"simple model: ": simple, "trees:        ": trees}.items():
    model.fit(train[NUMBERS + WORDS], train[LABEL])
    print(name, found(model.predict_proba(test[NUMBERS + WORDS])[:, 1]))
# [/train]

# [use]
# The list for the team, and the model in a file for next month
worklist = test.assign(chance=simple.predict_proba(test[NUMBERS + WORDS])[:, 1])
worklist = worklist.nlargest(CALLS, "chance")[[KEY, "chance"] + NUMBERS].round(2)
worklist.to_csv("starter_worklist.csv", index=False)
joblib.dump(simple, "starter_model.joblib")
print(worklist.head(3).to_string(index=False))
# [/use]
