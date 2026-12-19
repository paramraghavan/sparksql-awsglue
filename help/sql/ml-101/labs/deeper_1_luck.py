"""Go deeper: the model found 144 loans and the rule found 134. Is that more than luck?"""
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

loans = pd.read_csv("learn_loans.csv")
loans["is_broker"] = (loans.channel == "broker").astype(int)
features = ["credit_score", "dti", "ltv", "rate", "days_late_now", "is_broker", "times_late_12m"]
train, test = loans[loans.year == 2024], loans[loans.year == 2025]
model = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression())
chance = model.fit(train[features], train.went_60_late).predict_proba(test[features])[:, 1]

# [luck]
yes = test.went_60_late.to_numpy()
rule = (test.days_late_now * 100 + test.times_late_12m).to_numpy()

def found(score, rows, calls=400):
    best = np.argsort(-score[rows], kind="stable")[:calls]
    return yes[rows][best].sum()

rng = np.random.default_rng(0)
gain = []
for _ in range(2000):
    # another test set that could have been: draw loans again, with repeats
    rows = rng.integers(0, len(yes), len(yes))
    gain.append(found(chance, rows) - found(rule, rows))
low, high = np.percentile(gain, [2.5, 97.5])
print(f"the model finds {np.mean(gain):.0f} more loans, "
      f"95% range {low:.0f} to {high:.0f}")
better = np.mean(np.array(gain) > 0)
print(f"the model is better in {better:.0%} of the test sets")
# [/luck]
