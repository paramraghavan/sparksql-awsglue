"""Mortgage lab, step 1. Make invented loans and monthly payment records.
At work, replace this file with an export from your own systems."""
from pathlib import Path
import numpy as np
import pandas as pd

OUT = Path("data"); OUT.mkdir(exist_ok=True)
rng = np.random.default_rng(42)
N = 12_000
MONTHS = pd.date_range("2022-01-31", "2025-12-31", freq="ME")

start = rng.integers(0, 30, N)                       # month the loan begins
broker = (rng.random(N) < np.where(start > 20, .35, .10))
score = np.clip(rng.normal(np.where(broker, 690, 725), 50), 520, 850).round()
dti = np.clip(rng.normal(np.where(broker, 39, 34), 8), 5, 60).round(1)
ltv = np.clip(rng.normal(78, 12, N), 30, 97).round(1)
amount = (np.clip(rng.lognormal(12.5, .45, N), 60_000, 1_200_000) / 1000).round() * 1000
rate = np.clip(3.2 + start * .12 + (725 - score) * .006 + rng.normal(0, .3, N), 2.5, 9).round(3)
trouble = rng.normal(0, .7, N)                       # things we can't see in the data

bucket = np.zeros(N, int)                            # 0 = on time, 1 = 30 days late, ...
active = np.ones(N, bool); worst = np.zeros(N, int); rows = []
for i, month in enumerate(MONTHS):
    on = active & (i >= start)
    stress = .35 if month >= pd.Timestamp("2025-04-01") else 0     # harder times begin
    z = (-4.9 + (725 - score) * .011 + (dti - 34) * .035 + (ltv - 78) * .012
         + trouble + stress + np.where(bucket > 0, 2.9, 0) + np.where(worst > 0, .7, 0))
    miss = rng.random(N) < 1 / (1 + np.exp(-z))
    cure = rng.random(N) < .55
    bucket = np.where(on, np.where(miss, bucket + 1, np.where(cure, 0, bucket)), bucket)
    worst = np.maximum(worst, bucket)
    age = i - start
    balance = (amount * (1 - .0016 * age)).round(2)
    rows.append(pd.DataFrame({"loan_id": np.arange(N)[on] + 1, "month_end": month,
                              "days_past_due": bucket[on] * 30, "balance": balance[on]}))
    active &= ~(on & ((rng.random(N) < .006) | (bucket >= 6)))     # paid off, or foreclosed
pay = pd.concat(rows, ignore_index=True)
pay["received_on"] = pay.month_end + pd.Timedelta(days=3)          # the file arrives 3 days later

loans = pd.DataFrame({
    "loan_id": np.arange(N) + 1,
    "start_month": MONTHS[start], "amount": amount, "rate": rate,
    "credit_score": score, "dti": dti, "ltv": ltv,
    "channel": np.where(broker, "broker", "branch"),
    "hardship_flag": ((worst >= 2) & (rng.random(N) < .85)).astype(int),   # today's value!
})
# Real data is never clean. Add three common problems.
loans["credit_score"] = loans.credit_score.mask(rng.random(N) < .03)       # missing
loans.loc[rng.choice(N, 40, replace=False), "dti"] = 999                    # "unknown" as 999
again = pay.sample(500, random_state=1)                                     # sent twice
pay = pd.concat([pay, again.assign(received_on=again.received_on + pd.Timedelta(days=5))])

loans.to_csv(OUT / "loans.csv", index=False)
pay.to_csv(OUT / "payments.csv", index=False)
print(f"{len(loans):,} loans, {len(pay):,} payment rows in {OUT}/")
