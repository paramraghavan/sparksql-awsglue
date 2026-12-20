"""Fraud alerts for a company that buys mortgages. The company, the people, and the loans are invented.
Two nights: check the loans, save alerts, an investigator decides, and the next night finds more.
Uses its own labels, and removes them at the end."""
import random
import time
from datetime import date, timedelta
import pandas as pd
from graph import clear, load, run

pd.set_option("display.width", 160, "display.max_columns", 20, "display.max_colwidth", 80)
LABELS = ["Alert", "Loan", "Person", "House", "Employer", "PhoneNumber", "Lender"]
NIGHT_1 = date(2026, 3, 2)
NIGHT_2 = date(2026, 3, 3)

COLUMNS = ["id", "amount", "opened", "closed", "lender", "house", "borrower", "borrower_phone",
           "employer", "employer_phone", "seller", "seller_phone"]
KNOWN = [   # the loans of the story
 ("L1", 410000, "2026-02-20", None, "North Bank", "1 Oak St", "Ana", "555-0101", "Bright Cleaning", "555-0142", "Sam", "555-0142"),
 ("L2", 380000, "2026-02-10", None, "North Bank", "7 Elm St", "Ben", "555-0102", "City School", "555-0150", "Tom", "555-0160"),
 ("L3", 375000, "2026-02-19", None, "South Bank", "7 Elm St", "Ben", "555-0102", "City School", "555-0150", "Tom", "555-0160"),
 ("L4", 290000, "2021-05-03", "2026-02-12", "North Bank", "3 Pine St", "Cara", "555-0103", "Book Shop", "555-0151", "Uma", "555-0161"),
 ("L5", 260000, "2026-02-12", None, "South Bank", "3 Pine St", "Cara", "555-0103", "Book Shop", "555-0151", None, None),
 ("L6", 520000, "2026-02-25", None, "North Bank", "9 Lake Rd", "Dan", "555-0104", "County Hospital", "555-0199", "Tess", "555-0199"),
 ("L7", 335000, "2026-01-15", None, "South Bank", "5 Hill Rd", "Finn", "555-0106", "Bright Cleaning", "555-0142", "Vic", "555-0162"),
]
NEW_ON_NIGHT_2 = [
 ("L8", 450000, "2026-03-03", None, "South Bank", "2 Park Ave", "Eve", "555-0101", "Flower Shop", "555-0152", "Wes", "555-0163"),
]

def other_loans(n=20000):
    """Ordinary loans, so that the interesting ones are hard to see. 1 in 100 sellers gives the hospital's number."""
    random.seed(11)
    rows = []
    for i in range(n):
        job = random.randrange(n // 4)
        rows.append((f"N{i}", random.randrange(150, 700) * 1000, str(NIGHT_1 - timedelta(days=random.randrange(1, 720))), None,
                     f"Lender {i % 40}", f"{i} Main St", f"Buyer {i}", f"b-{i}", f"Company {job}", f"c-{job}",
                     f"Seller {i}", "555-0199" if i % 100 == 0 else f"s-{i}"))
    return rows

def load_loans(rows):
    load("""
UNWIND $rows AS r
MERGE (l:Loan {id: r.id})
  SET l.amount = r.amount, l.opened = date(r.opened), l.closed = date(r.closed)
MERGE (lender:Lender {name: r.lender})           MERGE (lender)-[:MADE]->(l)
MERGE (h:House {address: r.house})               MERGE (l)-[:FOR]->(h)
MERGE (b:Person {name: r.borrower})              MERGE (b)-[:BORROWS]->(l)
MERGE (bp:PhoneNumber {number: r.borrower_phone}) MERGE (b)-[:HAS_PHONE]->(bp)
MERGE (e:Employer {name: r.employer})            MERGE (b)-[:WORKS_FOR]->(e)
MERGE (ep:PhoneNumber {number: r.employer_phone}) MERGE (e)-[:HAS_PHONE]->(ep)
WITH l, r WHERE r.seller IS NOT NULL
MERGE (s:Person {name: r.seller})                MERGE (s)-[:SELLS_IN]->(l)
MERGE (sp:PhoneNumber {number: r.seller_phone})  MERGE (s)-[:HAS_PHONE]->(sp)
""", pd.DataFrame(rows, columns=COLUMNS))

TWO_LOANS = """MATCH (l:Loan)-[:FOR]->(h:House)<-[:FOR]-(other:Loan)
WHERE l.opened >= $since
  AND l.closed IS NULL AND other.closed IS NULL
  AND abs(duration.inDays(l.opened, other.opened).days) <= 30
MATCH (a:Lender)-[:MADE]->(l), (b:Lender)-[:MADE]->(other)
WHERE a <> b
RETURN l.id AS loan, 'two loans, one house' AS rule,
       h.address + ': also ' + other.id + ' from ' + b.name AS reason"""

FALSE_JOB = """MATCH (l:Loan)<-[:BORROWS]-(buyer:Person)-[:WORKS_FOR]->(job:Employer)
      -[:HAS_PHONE]->(n:PhoneNumber)<-[:HAS_PHONE]-(seller:Person)-[:SELLS_IN]->(l)
WHERE l.opened >= $since
  AND COUNT { (n)<--() } <= 10                  // not the number of a large company
RETURN l.id AS loan, 'false job?' AS rule,
       job.name + ' has the phone of the seller, ' + seller.name AS reason"""

NEAR_FRAUD = """MATCH (bad:Loan)<-[:BORROWS]-(q:Person)-[:HAS_PHONE|WORKS_FOR]->(x)
      <-[:HAS_PHONE|WORKS_FOR]-(p:Person)-[:BORROWS]->(l:Loan)
WHERE bad.confirmed_fraud_on <= $today
  AND l.opened >= $since AND l.confirmed_fraud_on IS NULL
  AND COUNT { (x)<--() } <= 10
RETURN DISTINCT l.id AS loan, 'near a known fraud' AS rule,
       'shares ' + coalesce(x.number, x.name) + ' with ' + bad.id AS reason"""

SAVE = """UNWIND $found AS f
MATCH (l:Loan {id: f.loan})
MERGE (a:Alert {key: f.loan + ' / ' + f.rule})
  ON CREATE SET a.reason = f.reason, a.created_on = $today, a.status = 'new'
MERGE (a)-[:ABOUT]->(l)"""

TO_DO = """MATCH (a:Alert {status: 'new'})-[:ABOUT]->(l:Loan)
RETURN l.id AS loan, l.amount AS amount, collect(a.reason) AS reasons
ORDER BY size(reasons) DESC, amount DESC"""

DECIDE = """MATCH (a:Alert)-[:ABOUT]->(l:Loan {id: $loan})
SET a.status = $answer, a.decided_on = $today
FOREACH (x IN CASE WHEN $answer = 'fraud' THEN [l] ELSE [] END |
  SET x.confirmed_fraud_on = $today)"""

def check(today):
    """Run all rules for the loans of the last 90 days, not only for the new ones."""
    found = []
    for rule in (TWO_LOANS, FALSE_JOB, NEAR_FRAUD):
        found += run(rule, today=today, since=today - timedelta(days=90)).to_dict("records")
    run(SAVE, found=found, today=today)

if __name__ == "__main__":
    clear(LABELS)
    for label, key in [("Loan", "id"), ("Person", "name"), ("House", "address"), ("Employer", "name"),
                       ("PhoneNumber", "number"), ("Lender", "name"), ("Alert", "key")]:
        run(f"CREATE CONSTRAINT mortgage_{label.lower()} IF NOT EXISTS FOR (n:{label}) REQUIRE n.{key} IS UNIQUE")
    run("CREATE INDEX mortgage_opened IF NOT EXISTS FOR (l:Loan) ON (l.opened)")
    run("CREATE INDEX mortgage_fraud IF NOT EXISTS FOR (l:Loan) ON (l.confirmed_fraud_on)")
    load_loans(other_loans())
    load_loans(KNOWN)
    print(f"{run('MATCH (l:Loan) RETURN count(l) AS n').n[0]:,} loans")

    print("\n=== Night 1")
    check(NIGHT_1)
    print(run(TO_DO).to_string(index=False))

    print("\n=== The next day: an investigator decides")
    run(DECIDE, loan="L1", answer="fraud", today=NIGHT_2)
    run(DECIDE, loan="L2", answer="ok", today=NIGHT_2)          # North Bank had cancelled its loan: a false alarm
    run(DECIDE, loan="L3", answer="ok", today=NIGHT_2)
    print("L1 is fraud. L2 and L3 are ok: North Bank had cancelled its loan")

    print("\n=== Night 2: one new loan, L8")
    load_loans(NEW_ON_NIGHT_2)
    check(NIGHT_2)
    print(run(TO_DO).to_string(index=False))
    before = run("MATCH (a:Alert) RETURN count(a) AS n").n[0]
    check(NIGHT_2)
    print("a second run adds", run("MATCH (a:Alert) RETURN count(a) AS n").n[0] - before, "alerts")

    print("\n=== How many alerts were right?")
    print(run("MATCH (a:Alert) WHERE a.status <> 'new' RETURN split(a.key, ' / ')[1] AS rule, count(*) AS decided, "
              "count(CASE a.status WHEN 'fraud' THEN 1 END) AS fraud ORDER BY rule").to_string(index=False))
    times = []
    for _ in range(11):
        t = time.perf_counter(); check(NIGHT_2); times.append((time.perf_counter() - t) * 1000)
    print(f"\none check of all rules: {sorted(times)[5]:.0f} ms")

    for name in [label.lower() for label in LABELS]:
        run(f"DROP CONSTRAINT mortgage_{name} IF EXISTS")
    run("DROP INDEX mortgage_opened IF EXISTS"); run("DROP INDEX mortgage_fraud IF EXISTS")
    clear(LABELS)
