"""Learn machine learning with one example: 22 short lessons about the same home loans.
All data is invented. Run everything:  python learn_loans.py
Or open this file in VS Code and run one lesson at a time: each "# %%" line starts a cell."""

# %% Lesson 1: the question
print("=== Lesson 1")
# [L1]
import numpy as np
import pandas as pd

loans = pd.read_csv("learn_loans.csv")
print(len(loans), "rows")
print(loans[["year", "loan_id", "credit_score", "days_late_now", "went_60_late"]].head(3))
# [/L1]

# %% Lesson 2: features and the label
print("=== Lesson 2")
# [L2]
label = "went_60_late"
print(loans[label].value_counts())
print("Share of yes:", round(loans[label].mean(), 3))
# [/L2]

# %% Lesson 3: look before you model
print("=== Lesson 3")
# [L3]
old = loans[loans.year == 2024]                       # look only at the older year
print(old.groupby("days_late_now")[label].agg(["count", "mean"]).round(3))

band = pd.cut(old.credit_score, [500, 600, 650, 700, 750, 850])
print(old.groupby(band, observed=True)[label].agg(["count", "mean"]).round(3))
# [/L3]

# %% Lesson 4: train and test
print("=== Lesson 4")
# [L4]
train = loans[loans.year == 2024].copy()
test = loans[loans.year == 2025].copy()
print("train:", len(train), "loans,", train[label].sum(), "yes")
print("test: ", len(test), "loans,", test[label].sum(), "yes")
# [/L4]

# %% Lesson 5: the baseline
print("=== Lesson 5")
# [L5]
CALLS = 400

def found(score):
    """Phone the 400 loans with the highest score. How many were real problems?"""
    return int(test.assign(score=score).nlargest(CALLS, "score")[label].sum())

random_order = np.random.default_rng(0).random(len(test))
print("phone 400 at random:   ", found(random_order))
print("phone late loans first:", found(test.days_late_now))
# [/L5]

# %% Lesson 6: a first model with one feature
print("=== Lesson 6")
# [L6]
from sklearn.linear_model import LogisticRegression

# 0 means a credit score of 700. One step is 50 points.
def steps(table):
    return ((table.credit_score.fillna(700) - 700) / 50).to_frame("score_steps")

one = LogisticRegression().fit(steps(train), train[label])
start, weight = one.intercept_[0], one.coef_[0][0]
print(f"start = {start:.2f}, weight = {weight:.2f}")

for credit_score in (600, 700, 800):
    total = start + weight * (credit_score - 700) / 50
    print(credit_score, "-> chance", round(1 / (1 + np.exp(-total)), 3))
# [/L6]

# %% Lesson 7: how it learns
print("=== Lesson 7")
# [L7]
x, y = steps(train).score_steps.to_numpy(), train[label].to_numpy()
start, weight = 0.0, 0.0                              # know nothing: every chance is 0.5
for step in range(1001):
    chance = 1 / (1 + np.exp(-(start + weight * x)))  # 1 guess
    if step in (0, 1, 10, 100, 1000):                 # 2 measure the mistake (the loss)
        loss = -np.mean(y * np.log(chance) + (1 - y) * np.log(1 - chance))
        print(f"step {step:4}  start {start:5.2f}  weight {weight:5.2f}  loss {loss:.3f}")
    start -= 0.5 * np.mean(chance - y)                # 3 correct both numbers a little
    weight -= 0.5 * np.mean((chance - y) * x)
# [/L7]

# %% Lesson 8: more features
print("=== Lesson 8")
# [L8]
from sklearn.impute import SimpleImputer
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

numbers = ["credit_score", "dti", "ltv", "rate", "days_late_now"]
model = make_pipeline(SimpleImputer(strategy="median"),   # fill the gaps
                      StandardScaler(),                   # same scale for all
                      LogisticRegression())
model.fit(train[numbers], train[label])
print(pd.Series(model[-1].coef_[0], index=numbers).round(2))
print("found with one feature:  ", found(one.predict_proba(steps(test))[:, 1]))
print("found with five features:", found(model.predict_proba(test[numbers])[:, 1]))
# [/L8]

# %% Lesson 9: words, and better features
print("=== Lesson 9")
# [L9]
for table in (train, test):
    table["is_broker"] = (table.channel == "broker").astype(int)   # a word becomes 0 or 1
features = numbers + ["is_broker", "times_late_12m"]               # and one fact from the past
model.fit(train[features], train[label])
chance = model.predict_proba(test[features])[:, 1]
print("found with seven features:", found(chance))
# [/L9]

# %% Lesson 10: a decision tree
print("=== Lesson 10")
# [L10]
from sklearn.tree import DecisionTreeClassifier, export_text

tree = DecisionTreeClassifier(max_depth=2, min_samples_leaf=50).fit(train[features], train[label])
print(export_text(tree, feature_names=features, show_weights=True))
print("found:", found(tree.predict_proba(test[features])[:, 1]))
# [/L10]

# %% Lesson 11: one number for the order
print("=== Lesson 11")
# [L11]
from sklearn.metrics import roc_auc_score

rng = np.random.default_rng(1)
yes = rng.choice(chance[test[label] == 1], 100_000)       # take one loan that went late
no = rng.choice(chance[test[label] == 0], 100_000)        # and one that did not
print("the late loan has the higher chance:", round((yes > no).mean(), 2))
print("the same number from scikit-learn:  ", round(roc_auc_score(test[label], chance), 2))
# [/L11]

# %% Lesson 12: overfitting
print("=== Lesson 12")
# [L12]
for depth in (1, 2, 4, 6, 10, None):
    t = DecisionTreeClassifier(max_depth=depth, random_state=0).fit(train[features], train[label])
    seen = roc_auc_score(train[label], t.predict_proba(train[features])[:, 1])
    new = roc_auc_score(test[label], t.predict_proba(test[features])[:, 1])
    print(f"questions in a row: {str(depth):4}  loans it has seen {seen:.2f}  new loans {new:.2f}")
# [/L12]

# %% Lesson 13: choose settings without the test set
print("=== Lesson 13")
# [L13]
from sklearn.model_selection import cross_val_score

for depth in (1, 2, 4, 6, 10):
    t = DecisionTreeClassifier(max_depth=depth, random_state=0)
    five = cross_val_score(t, train[features], train[label], cv=5, scoring="roc_auc")
    print(f"depth {depth:2}  five results {five.round(2)}  average {five.mean():.2f}")
# [/L13]

# %% Lesson 14: many trees
print("=== Lesson 14")
# [L14]
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier

contest = {
    "logistic regression": model,
    "one tree": DecisionTreeClassifier(max_depth=4, random_state=0),
    "random forest": RandomForestClassifier(300, min_samples_leaf=20, random_state=0),
    "boosted trees": HistGradientBoostingClassifier(max_iter=60, learning_rate=0.05,
                                                    max_leaf_nodes=8, random_state=0),
}
for name, m in contest.items():
    score = m.fit(train[features], train[label]).predict_proba(test[features])[:, 1]
    print(f"{name:20} found {found(score)}   AUC {roc_auc_score(test[label], score):.3f}")
# [/L14]

# %% Lesson 15: the four boxes
print("=== Lesson 15")
# [L15]
test["chance"] = model.predict_proba(test[features])[:, 1]
test["call"] = test.chance.rank(ascending=False, method="first") <= CALLS
print(pd.crosstab(test.call, test[label]))
print("accuracy:            ", round((test.call == test[label]).mean(), 3))
print("accuracy, always no: ", round((test[label] == 0).mean(), 3))
# [/L15]

# %% Lesson 16: precision and recall
print("=== Lesson 16")
# [L16]
for calls in (100, 400, 1000, 2000):
    picked = test.nlargest(calls, "chance")
    print(f"{calls:5} calls  precision {picked[label].mean():.2f}"
          f"  recall {picked[label].sum() / test[label].sum():.2f}")
# [/L16]

# %% Lesson 17: are the chances honest?
print("=== Lesson 17")
# [L17]
group = pd.qcut(test.chance, 5, labels=["lowest", "low", "middle", "high", "highest"])
print(test.groupby(group, observed=True).agg(
    loans=("chance", "size"), model_said=("chance", "mean"), really=(label, "mean")).round(3))
# [/L17]

# %% Lesson 18: a leak
print("=== Lesson 18")
# [L18]
leaky = features + ["hardship_flag"]
cheat = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression())
cheat.fit(train[leaky], train[label])
print("found without the flag:", found(test.chance))
print("found with the flag:   ", found(cheat.predict_proba(test[leaky])[:, 1]))
# [/L18]

# %% Lesson 19: why did this loan get this score?
print("=== Lesson 19")
# [L19]
one_loan = test.nlargest(1, "chance")
scaled = model[:-1].transform(one_loan[features])[0]        # how far from the average loan
push = pd.Series(scaled * model[-1].coef_[0], index=features)
print("loan", one_loan.loan_id.item(), " chance", round(one_loan.chance.item(), 2))
print(pd.DataFrame({"value": one_loan[features].iloc[0], "push": push})
        .sort_values("push", ascending=False).round(2))
# [/L19]

# %% Lesson 20: predict a number
print("=== Lesson 20")
# [L20]
from sklearn.linear_model import LinearRegression

for table in (train, test):
    begin = pd.to_datetime(table.start_month)
    table["month_number"] = (begin.dt.year - 2022) * 12 + begin.dt.month
    table["score_filled"] = table.credit_score.fillna(700)
new_loans = test[~test.loan_id.isin(train.loan_id)]         # loans it has never seen
inputs = ["score_filled", "month_number"]
line = LinearRegression().fit(train[inputs], train.rate)
guess = line.predict(new_loans[inputs])
print("new loans:", len(new_loans))
always_average = (new_loans.rate - train.rate.mean()).abs().mean()
with_model = (new_loans.rate - guess).abs().mean()
print("wrong by, if we always say the average:", round(always_average, 2))
print("wrong by, with the model:              ", round(with_model, 2))
# [/L20]

# %% Lesson 21: find groups without a label
print("=== Lesson 21")
# [L21]
from sklearn.cluster import KMeans

facts = ["credit_score", "dti", "ltv", "rate"]
ready = make_pipeline(SimpleImputer(strategy="median"), StandardScaler())
train["group"] = KMeans(3, n_init=10, random_state=0).fit_predict(ready.fit_transform(train[facts]))
print(train.groupby("group")[facts + [label]].mean().round(2)
        .assign(loans=train.group.value_counts()))
# [/L21]

# %% Lesson 22: save it, and use it
print("=== Lesson 22")
# [L22]
import joblib

joblib.dump(model, "learn_model.joblib")                  # training is over
saved = joblib.load("learn_model.joblib")                 # next month, in another program

new = pd.DataFrame([{"credit_score": 655, "dti": 44, "ltv": 88, "rate": 6.1,
                     "days_late_now": 30, "is_broker": 1, "times_late_12m": 2}])
answer = saved.predict_proba(new[features])[0, 1]
limit = test.chance.nlargest(CALLS).min()                 # the lowest chance that got a call
print("chance:", round(answer, 2), "->", "phone" if answer >= limit else "wait")
# [/L22]
