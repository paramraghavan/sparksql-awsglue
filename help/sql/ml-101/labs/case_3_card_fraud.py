"""Use case 3. Find card fraud when almost everything is normal.
All data is invented."""
import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest

# Invented payments: 2,000 cards, 90 days, and a few bursts of fraud
rng = np.random.default_rng(11); CARDS = 2000
usual = np.exp(rng.normal(3.5, .6, CARDS))
n = 150_000
card = rng.integers(0, CARDS, n)
normal = pd.DataFrame({"card_id": card,
    "paid_at": pd.Timestamp("2025-01-01") + pd.to_timedelta(rng.integers(0, 90 * 86400, n), unit="s"),
    "amount": (usual[card] * np.exp(rng.normal(0, .7, n))).round(2),
    "abroad": rng.random(n) < .03, "fraud": 0})
bursts = []
for c in rng.choice(CARDS, 110, replace=False):
    k = int(rng.integers(2, 7)); t = pd.Timestamp("2025-01-01") + pd.Timedelta(seconds=int(rng.integers(0, 89 * 86400)))
    bursts.append(pd.DataFrame({"card_id": c, "paid_at": t + pd.to_timedelta(np.sort(rng.integers(0, 3000, k)), unit="s"),
        "amount": (usual[c] * np.exp(rng.normal(.9, .8, k))).round(2), "abroad": rng.random(k) < .45, "fraud": 1}))
payments = pd.concat([normal, *bursts], ignore_index=True)

# [features]
rows = duckdb.sql("""
SELECT *,
       count(*) OVER last_hour                              AS payments_last_hour,
       coalesce(amount / avg(amount) OVER last_30_days, 1)  AS times_usual_amount
FROM payments
WINDOW last_hour AS (PARTITION BY card_id ORDER BY paid_at
                     RANGE BETWEEN INTERVAL 1 HOUR PRECEDING
                           AND INTERVAL 1 SECOND PRECEDING),
       last_30_days AS (PARTITION BY card_id ORDER BY paid_at
                        RANGE BETWEEN INTERVAL 30 DAY PRECEDING
                              AND INTERVAL 1 SECOND PRECEDING)
ORDER BY paid_at, card_id
""").df()
# [/features]

# [compare]
features = ["amount", "abroad", "payments_last_hour", "times_usual_amount"]
train, test = rows[rows.paid_at < "2025-03-01"], rows[rows.paid_at >= "2025-03-01"]
print(f"{len(test):,} test payments, {test.fraud.sum()} are fraud ({test.fraud.mean():.2%})")
print(f"Accuracy if you always say 'not fraud': {1 - test.fraud.mean():.2%}")

known = HistGradientBoostingClassifier(
    max_iter=100, learning_rate=0.05, min_samples_leaf=40, random_state=0,
).fit(train[features], train.fraud)
unusual = IsolationForest(n_estimators=200, random_state=0).fit(train[features])
scores = {
    "rule: amount only": test.amount,
    "rule: busy hour, then size": test.payments_last_hour * 10 + test.times_usual_amount,
    "unusual (no labels)": -unusual.score_samples(test[features]),
    "learned from labels": known.predict_proba(test[features])[:, 1],
}
REVIEWS = 100                                        # the team can check 100 payments
for name, score in scores.items():
    found = test.assign(s=score).nlargest(REVIEWS, "s").fraud.sum()
    share = found / test.fraud.sum()
    print(f"{name:28} {found:3} fraud in {REVIEWS} reviews, {share:.0%} of all fraud")
# [/compare]
