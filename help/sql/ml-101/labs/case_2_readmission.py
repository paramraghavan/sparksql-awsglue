"""Use case 2. Which patients may come back to hospital within 30 days?
All data is invented."""
import duckdb
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

# Invented hospital stays. Sicker patients come back sooner.
rng = np.random.default_rng(3); rows = []
for patient in range(1, 9001):
    sick, age = rng.normal(), int(np.clip(rng.normal(62, 16), 18, 98))
    day = pd.Timestamp("2023-01-01") + pd.Timedelta(days=int(rng.integers(0, 700)))
    while day < pd.Timestamp("2025-12-31"):
        nights = 1 + int(rng.poisson(np.exp(.9 + .3 * sick)))
        out = day + pd.Timedelta(days=nights)
        died = rng.random() < .015
        rows.append((patient, age, day, out, int(rng.poisson(max(1, 6 + 2 * sick))),
                     rng.random() < .12, died))
        if died: break
        soon = rng.random() < 1 / (1 + np.exp(-(-2.6 + .75 * sick + .012 * (age - 62) + .05 * nights)))
        day = out + pd.Timedelta(days=int(rng.integers(1, 30) if soon else rng.exponential(420) + 31))
stays = pd.DataFrame(rows, columns=["patient_id", "age", "admitted", "discharged",
                                    "medicines", "planned", "died"])
DATA_ENDS = "2025-12-31"

# [sql]
rows = duckdb.sql(f"""
WITH ordered AS (
  SELECT *,
         lead(admitted) OVER w AS next_admitted,
         lead(planned)  OVER w AS next_planned,
         count(*) OVER (PARTITION BY patient_id ORDER BY admitted
                        RANGE BETWEEN INTERVAL 365 DAY PRECEDING
                              AND INTERVAL 1 DAY PRECEDING) AS stays_last_year
  FROM stays
  WINDOW w AS (PARTITION BY patient_id ORDER BY admitted)
)
SELECT patient_id, discharged, age, medicines, stays_last_year,
       date_diff('day', admitted, discharged) AS nights,
       coalesce(next_admitted <= discharged + INTERVAL 30 DAY
                AND NOT next_planned, false)::INT AS back_in_30
FROM ordered
WHERE NOT died                                                -- can't come back
  AND discharged + INTERVAL 30 DAY <= DATE '{DATA_ENDS}'      -- 30 days have passed
ORDER BY discharged, patient_id
""").df()
# [/sql]

# [train]
features = ["age", "medicines", "stays_last_year", "nights"]
train = rows[rows.discharged < "2025-01-01"]
test = rows[rows.discharged >= "2025-02-01"]          # a 30-day gap for the label
model = make_pipeline(StandardScaler(), LogisticRegression()).fit(train[features], train.back_in_30)
test = test.assign(score=model.predict_proba(test[features])[:, 1])
print(f"{len(test):,} test stays, {test.back_in_30.mean():.1%} came back, "
      f"ROC AUC {roc_auc_score(test.back_in_30, test.score):.2f}")
# [/train]

# [calibration]
test["group"] = pd.qcut(test.score, 5, labels=["lowest", "low", "middle", "high", "highest"])
print(test.groupby("group", observed=True)
      .agg(stays=("score", "size"), predicted=("score", "mean"), came_back=("back_in_30", "mean"))
      .round(3).to_string())
# [/calibration]

# [groups]
called = test.nlargest(int(len(test) * 0.10), "score").index        # the nurses call the top 10%
test["called"] = test.index.isin(called)
test["age_group"] = pd.cut(test.age, [0, 50, 65, 80, 120],
                           labels=["under 51", "51-65", "66-80", "over 80"])
by_age = test.groupby("age_group", observed=True).apply(lambda g: pd.Series({
    "stays": len(g), "came_back": g.back_in_30.mean(), "called": g.called.mean(),
    "found": g.loc[g.back_in_30 == 1, "called"].mean()}))           # share of real cases we called
print(by_age.round(3).to_string())
# [/groups]
