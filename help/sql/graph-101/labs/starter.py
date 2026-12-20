"""A starter for your own graph. Copy this file, and change the five parts marked CHANGE.

Our example: a web shop. Which customers are connected, and by what?
It needs no other lab, and you can run it again and again.
"""
import pandas as pd
from graph import load, run

# [tables]
# CHANGE 1: your tables. At work, read them:
#   pd.read_csv("customers.csv")  or  pd.read_sql("SELECT ...", connection)
customers = pd.DataFrame(
    [(1, "Ana", "(555) 0101"), (2, "Ben", "555-0101"), (3, "Cara", "555-0303"),
     (4, "Dan", "unknown"), (5, "Eve", "unknown")],
    columns=["customer_id", "name", "phone"])
orders = pd.DataFrame(
    [(901, 1, "card A"), (902, 2, "card B"), (903, 3, "card B"),
     (904, 4, "card C"), (905, 5, "card D")],
    columns=["order_id", "customer_id", "card"])
# [/tables]

# [clean]
# CHANGE 2: write shared values in one form, and leave out values that mean "we don't know"
# keep only the digits: (555) 0101 becomes 5550101, and "unknown" becomes empty
customers["phone"] = customers["phone"].str.replace(r"\D", "", regex=True)
phones = customers[customers["phone"].str.len() >= 7]
# [/clean]

# [keys]
# CHANGE 3: one line for each kind of node: its label, and its key
for label, key in [("Buyer", "id"), ("Order", "id"),
                   ("PhoneNumber", "number"), ("Card", "number")]:
    run(f"""CREATE CONSTRAINT starter_{label.lower()} IF NOT EXISTS
            FOR (n:{label}) REQUIRE n.{key} IS UNIQUE""")
# [/keys]

# [load_all]
# CHANGE 4: rows become nodes, foreign keys and shared values become links
load("""
    UNWIND $rows AS row
    MERGE (b:Buyer {id: row.customer_id})
    SET b.name = row.name
""", customers)

load("""
    UNWIND $rows AS row
    MATCH (b:Buyer {id: row.customer_id})
    MERGE (p:PhoneNumber {number: row.phone})
    MERGE (b)-[:HAS_PHONE]->(p)
""", phones)

load("""
    UNWIND $rows AS row
    MATCH (b:Buyer {id: row.customer_id})
    MERGE (o:Order {id: row.order_id})
    MERGE (c:Card {number: row.card})
    MERGE (b)-[:PLACED]->(o)
    MERGE (o)-[:PAID_WITH]->(c)
""", orders)
# [/load_all]

# [check]
# Does the graph have every row? Compare with your tables
in_graph = run("""
    RETURN COUNT { (:Buyer) } AS buyers, COUNT { (:Buyer)-[:HAS_PHONE]->() } AS phones,
           COUNT { (:Buyer)-[:PLACED]->() } AS orders
""").iloc[0]
for name, table in [("buyers", customers), ("phones", phones), ("orders", orders)]:
    answer = "ok" if len(table) == in_graph[name] else "DIFFERENT"
    print(f"{name:8} table {len(table)}   graph {in_graph[name]}   {answer}")
# [/check]

# [ask]
# CHANGE 5: your question. Here: who is connected to this customer, and how?
QUESTION = """
    MATCH path = (me:Buyer {id: $id})-[:HAS_PHONE|PLACED|PAID_WITH*1..6]-(other:Buyer)
    WHERE other <> me
      // skip what too many people share, such as the phone of an office
      AND all(n IN nodes(path) WHERE n:Buyer OR COUNT { (n)--() } <= 10)
    // keep only the shortest way to each person
    WITH other, path ORDER BY length(path)
    WITH other, collect(path)[0] AS path
    RETURN other.name AS connected_to, length(path) AS steps,
           [n IN nodes(path) | coalesce(n.name, n.number, n.id)] AS how
    ORDER BY steps, connected_to
"""
# [/ask]
print("\nWho is connected to Ana?")
print(run(QUESTION, id=1).to_string(index=False))
print("\nWho is connected to Dan?")
print("nobody" if run(QUESTION, id=4).empty else run(QUESTION, id=4).to_string(index=False))

# To remove it:  MATCH (n:Buyer|Order|PhoneNumber|Card) DETACH DELETE n
