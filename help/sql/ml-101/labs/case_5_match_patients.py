"""Use case 5. Find the same patient in two systems.
All names and details are invented."""
import duckdb
import numpy as np
import pandas as pd

rng = np.random.default_rng(9)
first = "maria john wei fatima carlos anna david priya james elena omar lucy peter grace ivan nora".split()
last = "garcia smith chen khan lopez novak brown patel wilson rossi haddad king meyer lee petrov olsen".split()
N = 3000
hospital = pd.DataFrame({"hospital_id": np.arange(N), "first_name": rng.choice(first, N),
    "last_name": rng.choice(last, N),
    "born": pd.Timestamp("1940-01-01") + pd.to_timedelta(rng.integers(0, 25000, N), unit="D"),
    "zip": rng.integers(10000, 10060, N).astype(str)})

def typo(word):
    i = int(rng.integers(1, len(word) - 1))
    return word[:i] + word[i + 1] + word[i] + word[i + 2:] if rng.random() < .5 else word[:i] + word[i + 1:]

pharmacy = hospital.sample(1500, random_state=2).rename(columns={"hospital_id": "true_id"})
pharmacy["first_name"] = [typo(x) if rng.random() < .12 else x for x in pharmacy.first_name]
pharmacy["last_name"] = [typo(x) if rng.random() < .12 else x for x in pharmacy.last_name]
pharmacy["zip"] = np.where(rng.random(1500) < .15, rng.integers(10000, 10060, 1500).astype(str), pharmacy.zip)
swap = (rng.random(1500) < .04) & (pharmacy.born.dt.day <= 12)          # day and month swapped
pharmacy["born"] = [pd.Timestamp(b.year, b.day, b.month) if s else b for b, s in zip(pharmacy.born, swap)]
extra = pd.DataFrame({"true_id": -1, "first_name": rng.choice(first, 300), "last_name": rng.choice(last, 300),
    "born": pd.Timestamp("1940-01-01") + pd.to_timedelta(rng.integers(0, 25000, 300), unit="D"),
    "zip": rng.integers(10000, 10060, 300).astype(str)})                # not in the hospital at all
twins = hospital.sample(60, random_state=8).assign(true_id=-1).drop(columns="hospital_id")
twins["first_name"] = [rng.choice([f for f in first if f != x]) for x in twins.first_name]     # only one twin is in the hospital
pharmacy = pd.concat([pharmacy, extra, twins], ignore_index=True).rename_axis("pharmacy_id").reset_index()

exact = duckdb.sql("""SELECT count(*) AS n FROM pharmacy p JOIN hospital h
                      USING (first_name, last_name, born, zip)""").fetchall()[0][0]
print(f"Exact match finds {exact:,} of 1,500 patients")

# [match]
pairs = duckdb.sql("""
WITH candidates AS (                       -- compare only pairs that share something
  SELECT p.pharmacy_id, h.hospital_id, p.true_id,
         jaro_winkler_similarity(p.first_name, h.first_name) AS first_like,
         jaro_winkler_similarity(p.last_name,  h.last_name)  AS last_like,
         CASE WHEN p.born = h.born THEN 1.0
              WHEN year(p.born) = year(h.born)
               AND month(p.born) = day(h.born)
               AND day(p.born) = month(h.born) THEN 0.8    -- day and month swapped
              ELSE 0 END                                   AS born_like,
         (p.zip = h.zip)::INT                              AS same_zip
  FROM pharmacy p
  JOIN hospital h
    ON year(p.born) = year(h.born)
   AND (p.born = h.born OR p.zip = h.zip)
)
SELECT *, round(0.25 * first_like + 0.30 * last_like
                + 0.35 * born_like + 0.10 * same_zip, 3) AS score
FROM candidates
QUALIFY row_number() OVER (PARTITION BY pharmacy_id
                           ORDER BY score DESC, hospital_id) = 1
""").df()

# [/match]

# [decide]
pairs["decision"] = np.select([pairs.score >= .87, pairs.score >= .75],
                              ["match", "person decides"], "no match")
# [/decide]
pairs["correct"] = pairs.true_id == pairs.hospital_id
pairs["twin"] = pairs.pharmacy_id >= 1800

def show(title):
    print(f"\n{title}")
    print(pairs.groupby("decision").agg(pairs=("score", "size"), correct=("correct", "sum"),
                                        twins=("twin", "sum")).to_string())

show("Score only")
# [guard]
# Twins share a last name, birthday, and address. Never match them on score alone.
different_name = (pairs.decision == "match") & (pairs.first_like < 0.80)
pairs.loc[different_name, "decision"] = "person decides"
# [/guard]
show("Score, and the first name must be close")
