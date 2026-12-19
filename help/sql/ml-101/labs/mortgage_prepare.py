"""Run steps 2 and 3, and stop if a check fails."""
import sys
from pathlib import Path
import duckdb

with duckdb.connect("mortgage.duckdb") as db:
    db.execute(Path("mortgage_2_load_and_check.sql").read_text())
    checks = db.sql("SELECT *, bad_rows <= allowed AS ok FROM checks").df()
    print(checks.to_string(index=False))
    if not checks.ok.all():
        sys.exit("Stopped: fix the data before you build features.")

    db.execute(Path("mortgage_3_features.sql").read_text())
    print(db.sql("""SELECT count(*) AS training_rows, count(DISTINCT loan_id) AS loans,
                           round(100 * avg(went_60_late), 2) AS percent_yes
                    FROM training_rows""").df().to_string(index=False))
