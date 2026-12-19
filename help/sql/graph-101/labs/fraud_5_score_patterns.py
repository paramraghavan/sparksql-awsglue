"""The data is invented, so we know the truth. How good are the simple patterns?"""
import pandas as pd
from graph import run, statements

cases = pd.read_csv("data/truth_cases.csv")              # also the cases nobody has confirmed yet
rings = set(pd.read_csv("data/truth_rings.csv").customer_id)
kind = lambda k: set(cases[cases.kind == k].customer_id)
q = {t: s.rsplit("ORDER BY", 1)[0] for t, s in statements("fraud_4_patterns.cypher").items()}   # all rows

group = run(q["3 new group"].replace("RETURN count(c) AS customers_in_new_groups, max(people) AS largest_group", "RETURN c.id AS id"))
loop = run(q["5 loop"])
device = run(q["7 takeover"].replace("collect(DISTINCT c.id) AS customers,", "collect(DISTINCT c.id) AS customers, collect(DISTINCT c.id) AS ids,")
                            .replace("RETURN d.value", "RETURN ids, d.value"))
answers = {
    "new group (made-up people)": (set(group.id), rings),
    "mule": (set(run(q["4 mule"]).account), kind("money mule")),
    "loop": ({a for row in loop.accounts for a in row}, kind("money loop")),
    "takeover": ({c for row in device.ids for c in row}, kind("account takeover")),
}
for name, (found, real) in answers.items():
    print(f"{name:28} found {len(found):4}   right {len(found & real) / len(found):4.0%}   of all real cases {len(found & real) / len(real):4.0%}")
