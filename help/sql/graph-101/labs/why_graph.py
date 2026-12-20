"""Why a graph? The same four questions in SQL and in Cypher: first for 7 friends, then for 100,000 people.
SQL runs in SQLite, which is part of Python. Uses only Person nodes, and removes them at the end."""
import random
import sqlite3
import time
import pandas as pd
from graph import clear, load, run

# [small]
PEOPLE = [("Ana", "Austin"), ("Ben", "Boston"), ("Cara", "Austin"), ("Dan", "Dallas"),
          ("Eve", "Boston"), ("Finn", "Austin"), ("Zoe", "Dallas")]
FRIENDS = [("Ana", "Ben"), ("Ana", "Dan"), ("Ben", "Cara"), ("Cara", "Zoe"), ("Dan", "Eve"), ("Eve", "Finn")]
# [/small]

# question: (SQL, Cypher). The names of the two people are parameters.
KNOWS = ("""SELECT b
FROM knows
WHERE a = :me
ORDER BY b""",
"""MATCH (:Person {name: $me})-[:KNOWS]-(p)
RETURN p.name
ORDER BY p.name""")

FRIENDS_OF_FRIENDS = ("""SELECT DISTINCT k2.b
FROM knows k1
JOIN knows k2 ON k2.a = k1.b
WHERE k1.a = :me
  AND k2.b <> :me
ORDER BY k2.b""",
"""MATCH (:Person {name: $me})
      -[:KNOWS]-()-[:KNOWS]-(p)
RETURN DISTINCT p.name
ORDER BY p.name""")

CHAIN = ("""WITH RECURSIVE walk(person, steps, path) AS (
  SELECT :me, 0, :me
  UNION ALL
  SELECT k.b, w.steps + 1, w.path || ' - ' || k.b
  FROM walk w
  JOIN knows k ON k.a = w.person
  WHERE w.steps < 10
    AND instr(w.path, k.b) = 0      -- nobody twice
)
SELECT path
FROM walk
WHERE person = :other
ORDER BY steps
LIMIT 1""",
"""MATCH (me:Person {name: $me}),
      (other:Person {name: $other})
MATCH path = SHORTEST 1 (me)-[:KNOWS]-+(other)
RETURN [p IN nodes(path) | p.name] AS chain""")

CITIES = ("""SELECT city, count(*)
FROM person
GROUP BY city
ORDER BY city""",
"""MATCH (p:Person)
RETURN p.city, count(*)
ORDER BY p.city""")

# For many people, CHAIN in SQL keeps too many paths. This one is faster: it only counts the steps,
# and SQLite stops at the first answer.
STEPS = """WITH RECURSIVE walk(person, steps) AS (
  SELECT :me, 0
  UNION
  SELECT k.b, w.steps + 1
  FROM walk w JOIN knows k ON k.a = w.person
  WHERE w.steps < 10
)
SELECT steps FROM walk WHERE person = :other LIMIT 1"""

# A SQL expert can do what Neo4j does by itself: search from both ends, and stop in the middle.
# You must choose the limit. Three steps from each side finds chains of up to six steps.
BOTH_ENDS = """WITH RECURSIVE
from_me(person, steps) AS (
  SELECT :me, 0
  UNION
  SELECT k.b, f.steps + 1
  FROM from_me f JOIN knows k ON k.a = f.person
  WHERE f.steps < 3
),
from_other(person, steps) AS (
  SELECT :other, 0
  UNION
  SELECT k.b, f.steps + 1
  FROM from_other f JOIN knows k ON k.a = f.person
  WHERE f.steps < 3
)
SELECT min(m.steps + o.steps)
FROM from_me m JOIN from_other o ON o.person = m.person"""


def build(people, friends):
    """The same data in SQLite and in Neo4j. SQL needs each friendship twice, once for each direction."""
    people = pd.DataFrame(people, columns=["name", "city"])
    friends = pd.DataFrame(friends, columns=["a", "b"])
    db = sqlite3.connect(":memory:")
    people.to_sql("person", db, index=False)
    pd.concat([friends, friends.rename(columns={"a": "b", "b": "a"})]).to_sql("knows", db, index=False)
    db.execute("CREATE UNIQUE INDEX person_name ON person(name)")
    db.execute("CREATE INDEX person_city ON person(city)")
    db.execute("CREATE INDEX knows_ab ON knows(a, b)")
    db.execute("ANALYZE")
    clear(["Person"])
    run("CREATE INDEX why_person IF NOT EXISTS FOR (p:Person) ON (p.name)")
    run("CALL db.awaitIndexes()")
    load("UNWIND $rows AS r CREATE (:Person {name: r.name, city: r.city})", people)
    load("UNWIND $rows AS r MATCH (a:Person {name: r.a}) MATCH (b:Person {name: r.b}) CREATE (a)-[:KNOWS]->(b)", friends)
    return db


def ms(f, times=20):
    """The middle one of many times, in milliseconds."""
    f(); took = []
    for _ in range(times):
        t = time.perf_counter(); f(); took.append((time.perf_counter() - t) * 1000)
    return sorted(took)[times // 2]


if __name__ == "__main__":
    db = build(PEOPLE, FRIENDS)
    names = {"me": "Ana", "other": "Zoe"}
    print("=== 7 friends")
    for title, (sql, cypher) in [("Who does Ana know?", KNOWS), ("Whom do her friends know?", FRIENDS_OF_FRIENDS),
                                 ("How is Ana connected to Zoe?", CHAIN), ("How many people in each city?", CITIES)]:
        print(f"{title:32}SQL {db.execute(sql, names).fetchall()}   Cypher {run(cypher, **names).values.tolist()}")

    n = 100_000
    random.seed(7)
    people = [(f"Person {i}", random.choice(["Austin", "Boston", "Dallas"])) for i in range(n)]
    pairs = {tuple(sorted(random.sample(range(n), 2))) for _ in range(5 * n)}          # about 10 friends each
    db = build(people, [(f"Person {a}", f"Person {b}") for a, b in sorted(pairs)])
    tests = [{"me": f"Person {random.randrange(n)}", "other": f"Person {random.randrange(n)}"} for _ in range(10)]
    print(f"\n=== {n:,} people, {len(pairs):,} friendships. Middle time for 10 pairs of people")

    def compare(title, sql, cypher, same):
        assert all(same(db.execute(sql, t).fetchall(), run(cypher, **t)) for t in tests), title
        one = lambda f: sorted(ms(lambda: f(t), 5) for t in tests)[5]
        print(f"{title:32}SQL {one(lambda t: db.execute(sql, t).fetchall()):8.1f} ms   Cypher {one(lambda t: run(cypher, **t)):8.1f} ms")

    rows = lambda a, b: [list(r) for r in a] == b.values.tolist()
    compare("Who do I know?", *KNOWS, rows)
    compare("Whom do my friends know?", *FRIENDS_OF_FRIENDS, rows)
    compare("How am I connected to X?", STEPS, CHAIN[1], lambda a, b: a[0][0] == len(b.chain[0]) - 1)
    compare("The same, SQL from both ends", BOTH_ENDS, CHAIN[1], lambda a, b: a[0][0] == len(b.chain[0]) - 1)
    compare("How many people in each city?", *CITIES, rows)
    print("steps between the pairs:", [db.execute(STEPS, t).fetchone()[0] for t in tests])
    clear(["Person"])
    run("DROP INDEX why_person IF EXISTS")
