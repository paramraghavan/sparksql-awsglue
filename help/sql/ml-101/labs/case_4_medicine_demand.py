"""Use case 4. How many packs of each medicine will the pharmacy need?
All data is invented."""
import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

# Invented weekly sales: winter peaks, slow growth, and noise
rng = np.random.default_rng(5); weeks = pd.date_range("2021-01-04", "2025-12-29", freq="W-MON")
rows = []
for drug in range(40):
    base, winter, growth = np.exp(rng.normal(4, .6)), rng.uniform(0, .8), rng.normal(.06, .05)
    t = np.arange(len(weeks)); season = 1 + winter * np.cos(2 * np.pi * (weeks.isocalendar().week.to_numpy(float) - 3) / 52)
    packs = rng.poisson(base * season * (1 + growth * t / 52) * np.exp(rng.normal(0, .10, len(t))))
    rows.append(pd.DataFrame({"drug": f"drug_{drug:02}", "week": weeks, "packs": packs}))
sales = pd.concat(rows, ignore_index=True)

# [features]
rows = duckdb.sql("""
SELECT drug, week, packs,
       week(week)              AS week_of_year,
       lag(packs, 2)  OVER w   AS packs_2_weeks_ago,     -- 2, not 1: we order 2 weeks ahead
       lag(packs, 52) OVER w   AS packs_last_year,
       avg(packs) OVER (w ROWS BETWEEN 9 PRECEDING AND 2 PRECEDING)   AS avg_8_weeks,
       avg(packs) OVER (w ROWS BETWEEN 59 PRECEDING AND 52 PRECEDING) AS avg_8_weeks_last_year
FROM sales
WINDOW w AS (PARTITION BY drug ORDER BY week)
QUALIFY packs_last_year IS NOT NULL
ORDER BY week, drug
""").df()
# [/features]

# [backtest]
features = ["week_of_year", "packs_2_weeks_ago", "packs_last_year",
            "avg_8_weeks", "avg_8_weeks_last_year"]

def fit(train, **options):
    model = HistGradientBoostingRegressor(max_iter=150, learning_rate=0.05,
                                          random_state=0, **options)
    return model.fit(train[features], train.packs)

parts = []
for start in pd.date_range("2025-01-06", "2025-10-06", freq="13W-MON"):   # four tests
    end = start + pd.Timedelta(weeks=13)
    train = rows[rows.week < start - pd.Timedelta(weeks=1)]     # known two weeks ahead
    test = rows[(rows.week >= start) & (rows.week < end)].copy()
    test["model"] = fit(train, loss="poisson").predict(test[features])
    enough = fit(train, loss="quantile", quantile=0.9)
    test["order_up_to"] = enough.predict(test[features])
    parts.append(test)
done = pd.concat(parts)

for name, guess in {"same as last year": done.packs_last_year,
                    "average of 8 weeks": done.avg_8_weeks,
                    "model": done.model}.items():
    print(f"{name:20} wrong by {abs(done.packs - guess).sum() / done.packs.sum():.1%} of packs sold")
enough = (done.packs <= done.order_up_to).mean()
print(f"Weeks when the 'order up to' amount was enough: {enough:.0%}")
# [/backtest]
print(done[done.week == "2025-10-20"].head(3)[["drug", "packs", "packs_last_year", "model", "order_up_to"]].round(0).to_string(index=False))
