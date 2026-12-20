"""The same eight questions in SQL and in Cypher, on the same small data. Are the answers equal?
SQL runs in SQLite, which is part of Python. Cypher runs in your Neo4j."""
import sqlite3
from graph import run

TABLES = """
CREATE TABLE person  (id INTEGER PRIMARY KEY, name TEXT, city TEXT);
CREATE TABLE card    (id INTEGER PRIMARY KEY, person_id INTEGER REFERENCES person(id));
CREATE TABLE shop    (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE payment (card_id INTEGER REFERENCES card(id),
                      shop_id INTEGER REFERENCES shop(id), amount INTEGER);

INSERT INTO person  VALUES (1, 'Ana', 'Austin'), (2, 'Ben', 'Boston'), (3, 'Cara', 'Austin');
INSERT INTO card    VALUES (11, 1), (12, 1), (21, 2);
INSERT INTO shop    VALUES (7, 'Grocery'), (8, 'Cafe');
INSERT INTO payment VALUES (11, 7, 40), (11, 8, 5), (12, 7, 60), (21, 8, 7), (21, 8, 8);
"""

GRAPH = """
CREATE (ana:Person  {id: 1, name: 'Ana',  city: 'Austin'}),
       (ben:Person  {id: 2, name: 'Ben',  city: 'Boston'}),
       (cara:Person {id: 3, name: 'Cara', city: 'Austin'}),
       (grocery:Shop {id: 7, name: 'Grocery'}),
       (cafe:Shop    {id: 8, name: 'Cafe'}),
       (ana)-[:HAS]->(c11:Card {id: 11}),
       (ana)-[:HAS]->(c12:Card {id: 12}),
       (ben)-[:HAS]->(c21:Card {id: 21}),
       (c11)-[:PAID {amount: 40}]->(grocery),
       (c11)-[:PAID {amount: 5}]->(cafe),
       (c12)-[:PAID {amount: 60}]->(grocery),
       (c21)-[:PAID {amount: 7}]->(cafe),
       (c21)-[:PAID {amount: 8}]->(cafe)
"""

CLEAN = "MATCH (n:Person|Card|Shop) DETACH DELETE n"

# (question, SQL, Cypher)
QUESTIONS = [
("1. Who lives in Austin?",
"""SELECT p.name
FROM person p
WHERE p.city = 'Austin'
ORDER BY p.name""",
"""MATCH (p:Person)
WHERE p.city = 'Austin'
RETURN p.name
ORDER BY p.name"""),

("2. Which cards does Ana have?",
"""SELECT c.id
FROM person p
JOIN card c ON c.person_id = p.id
WHERE p.name = 'Ana'
ORDER BY c.id""",
"""MATCH (p:Person)-[:HAS]->(c:Card)
WHERE p.name = 'Ana'
RETURN c.id
ORDER BY c.id"""),

("3. Where did Ana pay, and how much?",
"""SELECT s.name, pay.amount
FROM person p
JOIN card c      ON c.person_id = p.id
JOIN payment pay ON pay.card_id = c.id
JOIN shop s      ON s.id = pay.shop_id
WHERE p.name = 'Ana'
ORDER BY pay.amount""",
"""MATCH (p:Person)-[:HAS]->(:Card)
      -[pay:PAID]->(s:Shop)
WHERE p.name = 'Ana'
RETURN s.name, pay.amount
ORDER BY pay.amount"""),

("4. Who paid more than 50 in total?",
"""SELECT p.name, sum(pay.amount) AS total
FROM person p
JOIN card c      ON c.person_id = p.id
JOIN payment pay ON pay.card_id = c.id
GROUP BY p.id, p.name
HAVING sum(pay.amount) > 50""",
"""MATCH (p:Person)-[:HAS]->(:Card)
      -[pay:PAID]->(:Shop)
WITH p, sum(pay.amount) AS total
WHERE total > 50
RETURN p.name, total"""),

("5. How many cards does each person have? Show 0 too.",
"""SELECT p.name, count(c.id) AS cards
FROM person p
LEFT JOIN card c ON c.person_id = p.id
GROUP BY p.id, p.name
ORDER BY p.name""",
"""MATCH (p:Person)
OPTIONAL MATCH (p)-[:HAS]->(c:Card)
RETURN p.name, count(c) AS cards
ORDER BY p.name"""),

("6. Who has never paid at the Grocery?",
"""SELECT p.name
FROM person p
WHERE NOT EXISTS (
  SELECT 1
  FROM card c
  JOIN payment pay ON pay.card_id = c.id
  JOIN shop s      ON s.id = pay.shop_id
  WHERE c.person_id = p.id
    AND s.name = 'Grocery')
ORDER BY p.name""",
"""MATCH (p:Person)
WHERE NOT EXISTS {
  (p)-[:HAS]->(:Card)
     -[:PAID]->(:Shop {name: 'Grocery'})
}
RETURN p.name
ORDER BY p.name"""),

("7. Who else pays in the same shops as Ana?",
"""SELECT DISTINCT p2.name, s.name
FROM person p1
JOIN card c1      ON c1.person_id = p1.id
JOIN payment pay1 ON pay1.card_id = c1.id
JOIN shop s       ON s.id = pay1.shop_id
JOIN payment pay2 ON pay2.shop_id = s.id
JOIN card c2      ON c2.id = pay2.card_id
JOIN person p2    ON p2.id = c2.person_id
WHERE p1.name = 'Ana'
  AND p2.id <> p1.id""",
"""MATCH (p1:Person {name: 'Ana'})
      -[:HAS]->(:Card)-[:PAID]->(s:Shop)
      <-[:PAID]-(:Card)<-[:HAS]-(p2:Person)
WHERE p2 <> p1
RETURN DISTINCT p2.name, s.name"""),

("8. Add Dan. If he is there already, change his city.",
"""INSERT INTO person (id, name, city)
VALUES (4, 'Dan', 'Dallas')
ON CONFLICT (id)
DO UPDATE SET city = excluded.city""",
"""MERGE (p:Person {id: 4})
  ON CREATE SET p.name = 'Dan'
SET p.city = 'Dallas'"""),
]

if __name__ == "__main__":
    db = sqlite3.connect(":memory:")
    db.executescript(TABLES)
    run(CLEAN)
    run(GRAPH)
    for title, sql, cypher in QUESTIONS:
        if title.startswith("8"):                         # run it twice: there must be only one Dan
            for _ in range(2):
                db.execute(sql); run(cypher)
            sql = "SELECT id, name, city FROM person WHERE id = 4"
            cypher = "MATCH (p:Person {id: 4}) RETURN p.id, p.name, p.city"
        from_sql = [tuple(r) for r in db.execute(sql)]
        table = run(cypher)
        from_graph = [tuple(r) for r in table.itertuples(index=False)]
        print(f"\n{title}\n  SQL    {from_sql}\n  Cypher {from_graph}\n  the same: {from_sql == from_graph}")
    run(CLEAN)
