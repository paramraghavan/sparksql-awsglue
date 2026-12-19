"""Run a .cypher file and print each result:  python run_cypher.py fraud_1_first_graph.cypher
Run only one part, by its number or title:    python run_cypher.py fraud_4_patterns.cypher 5"""
import sys
import pandas as pd
from graph import run, statements

pd.set_option("display.width", 120, "display.max_columns", 20, "display.max_colwidth", 70)
if len(sys.argv) < 2:
    sys.exit("Give a file, for example: python run_cypher.py fraud_1_first_graph.cypher")
parts = statements(sys.argv[1])
if len(sys.argv) > 2:
    want = " ".join(sys.argv[2:])
    chosen = {t: c for t, c in parts.items() if want in (t, t.split()[0])}
    if not chosen:
        sys.exit(f"No part {want!r}. Choose one of: " + ", ".join(parts))
    parts = chosen

for title, cypher in parts.items():
    print("===", title)
    for one in cypher.split(";\n"):                       # a title can have several statements
        rows = run(one)
        print(rows.to_string(index=False) if len(rows) else "(done)")
