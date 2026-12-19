"""Go deeper: the chances are too low. Correct them without training again.
Run mortgage_run_all.py first."""
import duckdb
import joblib
import numpy as np

# [recalibrate]
def log_odds(p):
    return np.log(p / (1 - p))

def correct(p, shift):
    return 1 / (1 + np.exp(-(log_odds(p) + shift)))     # the order of the loans stays the same

def find_shift(p, happened):
    """The one number that makes the average chance equal to what really happened."""
    low, high = -5.0, 5.0
    for _ in range(50):
        middle = (low + high) / 2
        low, high = (middle, high) if correct(p, middle).mean() < happened else (low, middle)
    return middle

model = joblib.load("model_2025-10-01.joblib")
with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    rows = db.sql("SELECT * FROM training_rows WHERE as_of >= DATE '2025-01-05'").df()
rows["chance"] = model.predict_proba(rows[list(model.feature_names_in_)])[:, 1]

# On 5 July 2025, the newest answers we have are for the loans of 5 January 2025.
january, july = rows[rows.as_of == "2025-01-05"], rows[rows.as_of == "2025-07-05"]
shift = find_shift(january.chance, january.went_60_late.mean())
print(f"shift learned on January: {shift:.2f}")
print(f"July, before:  expected {july.chance.mean():.1%}")
print(f"July, after:   expected {correct(july.chance, shift).mean():.1%}")
print(f"July, really:           {july.went_60_late.mean():.1%}")
# [/recalibrate]
