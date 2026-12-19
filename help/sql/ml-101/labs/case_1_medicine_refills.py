"""Use case 1. Run the SQL file and show the result."""
from pathlib import Path
import duckdb

print(duckdb.execute(Path("case_1_medicine_refills.sql").read_text()).df().to_string(index=False))
