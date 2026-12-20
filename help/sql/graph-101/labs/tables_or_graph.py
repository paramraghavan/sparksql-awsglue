"""Tables or graph? Three people share a phone and a laptop. Then a new kind of link arrives: what must change?
SQL runs in SQLite, which is part of Python. Uses only Person nodes and what they are linked to, and removes them at the end."""
import sqlite3
from graph import run

TABLES = """
CREATE TABLE person       (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE phone        (id INTEGER PRIMARY KEY, number TEXT);
CREATE TABLE person_phone (person_id INTEGER, phone_id INTEGER);
INSERT INTO person       VALUES (1, 'Ana'), (2, 'Ben'), (3, 'Cara');
INSERT INTO phone        VALUES (1, '555-0101'), (2, '555-0303');
INSERT INTO person_phone VALUES (1, 1), (2, 1), (3, 2);
"""

GRAPH = """
CREATE (ana:Person {name: 'Ana'}), (ben:Person {name: 'Ben'}), (cara:Person {name: 'Cara'}),
       (p1:Phone {number: '555-0101'}), (p2:Phone {number: '555-0303'}),
       (ana)-[:HAS]->(p1), (ben)-[:HAS]->(p1), (cara)-[:HAS]->(p2)
"""

PHONE_SQL = """SELECT p2.name
FROM person p1
JOIN person_phone a ON a.person_id = p1.id
JOIN person_phone b ON b.phone_id = a.phone_id
JOIN person p2      ON p2.id = b.person_id
WHERE p1.name = 'Ana'
  AND p2.id <> p1.id"""

PHONE_CYPHER = """MATCH (:Person {name: 'Ana'})
      -[:HAS]->()<-[:HAS]-(p)
RETURN p.name"""

# The bank now records laptops too. Ana and Cara use the same one.
ADD_SQL = """CREATE TABLE laptop (
  id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE person_laptop (
  person_id INTEGER, laptop_id INTEGER);
INSERT INTO laptop VALUES (1, 'laptop 4');
INSERT INTO person_laptop
VALUES (1, 1), (3, 1);"""

ADD_CYPHER = """MATCH (ana:Person {name: 'Ana'}),
      (cara:Person {name: 'Cara'})
CREATE (ana)-[:USES]->
       (:Laptop {name: 'laptop 4'})
       <-[:USES]-(cara)"""

BOTH_SQL = PHONE_SQL + """
UNION
SELECT p2.name
FROM person p1
JOIN person_laptop a ON a.person_id = p1.id
JOIN person_laptop b ON b.laptop_id = a.laptop_id
JOIN person p2       ON p2.id = b.person_id
WHERE p1.name = 'Ana'
  AND p2.id <> p1.id"""

BOTH_CYPHER = """MATCH (:Person {name: 'Ana'})
      -[:HAS|USES]->()<-[:HAS|USES]-(p)
RETURN DISTINCT p.name"""

CLEAN = "MATCH (p:Person) OPTIONAL MATCH (p)--(x) DETACH DELETE p, x"

if __name__ == "__main__":
    db = sqlite3.connect(":memory:")
    db.executescript(TABLES)
    run(CLEAN)
    run(GRAPH)

    def both(title, sql, cypher):
        from_sql = sorted(r[0] for r in db.execute(sql))
        from_graph = sorted(run(cypher)["p.name"])
        print(f"{title:42}SQL {from_sql}   Cypher {from_graph}   the same: {from_sql == from_graph}")

    both("Who shares a phone with Ana?", PHONE_SQL, PHONE_CYPHER)
    db.executescript(ADD_SQL)
    run(ADD_CYPHER)
    print("--- laptops added")
    both("The old question still works", PHONE_SQL, PHONE_CYPHER)
    both("Who shares a phone or a laptop with Ana?", BOTH_SQL, BOTH_CYPHER)
    run(CLEAN)
