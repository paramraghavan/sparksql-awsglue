"""Prepayment project, step 1. Make invented loans, an invented market rate, and monthly records.
At work, replace this file with an export from your own systems."""
from pathlib import Path
import numpy as np
import pandas as pd

OUT = Path("data"); OUT.mkdir(exist_ok=True)
rng = np.random.default_rng(11)
N = 15_000
MONTHS = pd.date_range("2018-01-31", "2025-12-31", freq="ME")

# [market]
# An invented market rate for new loans: it falls, stays low, rises fast, then falls again.
years = [2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026]
level = [4.4, 4.5, 3.7, 2.9, 3.3, 6.4, 6.9, 6.6, 5.4]
when = MONTHS.year + (MONTHS.month - 1) / 12
market = (np.interp(when, years, level) + rng.normal(0, .06, len(MONTHS))).round(2)
# [/market]

start = rng.integers(0, 76, N)                                  # month the loan begins
score = np.clip(rng.normal(730, 45, N), 580, 850).round()
amount = (np.clip(rng.lognormal(12.5, .5, N), 60_000, 1_200_000) / 1000).round() * 1000
rate = (market[start] + (730 - score) * .005 + rng.normal(0, .25, N)).round(3)
slow = rng.gamma(4, .25, N)                                     # some people never hurry

alive, tired, rows = np.ones(N, bool), np.zeros(N), []
for i, month in enumerate(MONTHS):
    on = alive & (i >= start)
    age = i - start
    saving = rate - market[i]                                   # what a new loan would save
    # [truth]
    move = .006 * np.minimum(age / 24, 1) * (1 + .35 * np.sin((month.month - 3) * np.pi / 6))
    refinance = (.055 / (1 + np.exp(-4 * (saving - .9))) * np.minimum(age / 9, 1)
                 * np.clip((amount / 270_000) ** .5, .5, 1.6) * np.clip((score - 560) / 170, .2, 1.3)
                 * np.exp(-.05 * tired))                        # who has waited long, waits longer
    # [/truth]
    paid = on & (rng.random(N) < np.clip((move + refinance) * slow, 0, .6))
    rows.append(pd.DataFrame({"loan_id": np.arange(N)[on] + 1, "month_end": month,
                              "balance": (amount * (1 - .0017 * age)).round()[on],
                              "paid_off": paid[on].astype(int)}))
    tired += on & (saving > .75)
    alive &= ~paid

pay = pd.concat(rows, ignore_index=True)
loans = pd.DataFrame({"loan_id": np.arange(N) + 1, "start_month": MONTHS[start],
                      "amount": amount, "rate": rate, "credit_score": score})
loans.to_csv(OUT / "prepay_loans.csv", index=False)
pay.to_csv(OUT / "prepay_months.csv", index=False)
pd.DataFrame({"month_end": MONTHS, "market_rate": market}).to_csv(OUT / "market_rate.csv", index=False)
print(f"{N:,} loans, {len(pay):,} monthly rows, {pay.paid_off.sum():,} loans paid off early")
