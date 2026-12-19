"""Your turn: will a patient miss the appointment? The steps of the lessons, in short form.
All data is invented. Run: python learn_clinic.py"""
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression

# 1. History: one row for each past appointment
rng = np.random.default_rng(7)
n = 2000
history = pd.DataFrame({
    "days_waited": rng.integers(0, 60, n),
    "missed_before": rng.poisson(0.5, n),
})
chance = 1 / (1 + np.exp(-(-2.6 + 0.035 * history.days_waited
                           + 0.8 * history.missed_before)))
history["missed"] = (rng.random(n) < chance).astype(int)
print(history.head(3).to_string(index=False))

# 2. Keep some rows aside, so the test is fair
train, test = history.iloc[:1500], history.iloc[1500:]
features = ["days_waited", "missed_before"]

# 3. Learn the pattern
model = LogisticRegression().fit(train[features], train["missed"])

# 4. Check it on rows it has never seen
score = model.predict_proba(test[features])[:, 1]
top = test.assign(score=score).nlargest(100, "score")
print(f"Missed, all test patients:     {test.missed.mean():.0%}")
print(f"Missed, 100 highest scores:    {top.missed.mean():.0%}")

# 5. Use it on new appointments
new = pd.DataFrame({"days_waited": [3, 45], "missed_before": [0, 2]})
new["chance"] = model.predict_proba(new[features])[:, 1].round(2)
print(new.to_string(index=False))
