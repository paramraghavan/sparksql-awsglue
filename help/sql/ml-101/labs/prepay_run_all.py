"""Run the whole prepayment project in order. Stop at the first failure."""
import subprocess
import sys

for step in ("prepay_1_make_data.py", "prepay_3_train.py",       # step 3 also runs the SQL of step 2
             "prepay_4_survival.py", "prepay_5_what_if.py"):
    print(f"\n=== {step}", flush=True)
    subprocess.run([sys.executable, step], check=True)
