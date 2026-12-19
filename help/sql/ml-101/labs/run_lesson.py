"""Show and run one lesson from learn_loans.py:  python run_lesson.py 1
The earlier lessons run first, silently, because each lesson builds on them."""
import contextlib
import io
import re
import sys

cells = re.split(r"^# %% ", open("learn_loans.py").read(), flags=re.M)[1:]      # one cell for each lesson
if len(sys.argv) != 2 or not sys.argv[1].isdigit() or not 1 <= int(sys.argv[1]) <= len(cells):
    sys.exit(f"Give a lesson from 1 to {len(cells)}, for example: python run_lesson.py 1")
number = int(sys.argv[1])

names = {}
with contextlib.redirect_stdout(io.StringIO()):
    for cell in cells[:number - 1]:
        exec("# " + cell, names)

print("\n".join(line for line in cells[number - 1].strip().splitlines()[2:] if not re.match(r"# \[/?L\d+\]", line)))
print("\n--- you see ---")
exec("# " + cells[number - 1].replace(f'print("=== Lesson {number}")', ""), names)
