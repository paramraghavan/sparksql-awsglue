"""Load the CSV files into Neo4j. Safe to run twice: the second run changes nothing."""
import time
import pandas as pd
from graph import run, load

start = time.time()
# [constraints]  first of all: one unique key for each kind of node
for label, key in [("Customer", "id"), ("Account", "id"), ("Merchant", "id"),
                   ("Phone", "value"), ("Address", "value"), ("Device", "value")]:
    run(f"CREATE CONSTRAINT {label.lower()}_key IF NOT EXISTS FOR (n:{label}) REQUIRE n.{key} IS UNIQUE")
run("CREATE INDEX sent_at IF NOT EXISTS FOR ()-[t:SENT]-() ON (t.at)")
# [/constraints]

read = lambda name: pd.read_csv(f"data/{name}.csv")

# [nodes]
load("""
UNWIND $rows AS r
MERGE (c:Customer {id: r.customer_id})
  SET c.name = r.name, c.joined = date(r.joined)
MERGE (a:Account {id: r.customer_id})
MERGE (c)-[:OWNS]->(a)
""", read("customers"))
# [/nodes]

# [identifiers]
used = read("used")
for kind, label, rel in [("phone", "Phone", "HAS_PHONE"), ("address", "Address", "LIVES_AT"),
                         ("device", "Device", "USES_DEVICE")]:
    load(f"""
    UNWIND $rows AS r
    MATCH (c:Customer {{id: r.customer_id}})
    MERGE (i:{label} {{value: r.value}})
      ON CREATE SET i:Identifier
    MERGE (c)-[u:{rel}]->(i)
      ON CREATE SET u.first_seen = localdatetime(replace(r.first_seen, ' ', 'T'))
    """, used[used.kind == kind])
# [/identifiers]

# [events]
load("""
UNWIND $rows AS r
MATCH (a:Account {id: r.from_id}), (b:Account {id: r.to_id})
MERGE (a)-[t:SENT {id: r.transfer_id}]->(b)
  ON CREATE SET t.amount = r.amount, t.at = localdatetime(replace(r.at, ' ', 'T'))
""", read("transfers"))
# [/events]
load("""
UNWIND $rows AS r
MATCH (c:Customer {id: r.customer_id})
MERGE (m:Merchant {id: r.merchant_id})
MERGE (c)-[p:PAID {id: r.payment_id}]->(m)
  ON CREATE SET p.amount = r.amount, p.at = localdatetime(replace(r.at, ' ', 'T')), p.disputed = r.disputed
""", read("card_payments"))
load("""
UNWIND $rows AS r
MATCH (c:Customer {id: r.customer_id})
SET c.fraud_kind = r.kind, c.fraud_confirmed_on = date(r.confirmed_on)
""", read("fraud_cases"))

print(run("MATCH (n:Customer|Account|Phone|Address|Device|Merchant) RETURN labels(n)[0] AS label, count(*) AS nodes ORDER BY nodes DESC, label").to_string(index=False))
print(run("MATCH (:Customer|Account)-[r]->() RETURN type(r) AS relationship, count(*) AS how_many ORDER BY how_many DESC").to_string(index=False))
