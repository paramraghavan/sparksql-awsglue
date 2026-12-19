"""Run the whole mortgage pipeline in order. Stop at the first failure."""
import subprocess
import sys
import time

STEPS = ["mortgage_1_make_data.py", "mortgage_prepare.py", "mortgage_4_train.py",
         "mortgage_5_score.py", "mortgage_6_monitor.py"]

for step in STEPS:
    print(f"\n=== {step}", flush=True)
    began = time.time()
    subprocess.run([sys.executable, step], check=True)     # an error here stops the run
    print(f"=== done in {time.time() - began:.1f} s", flush=True)
