"""From tables to a graph: a small airline with every kind of key. SQLite holds the tables."""
import sqlite3
import pandas as pd
from graph import clear, load, run

pd.set_option("display.width", 120)
db = sqlite3.connect(":memory:")
db.execute("PRAGMA foreign_keys = ON")

# [tables]
TABLES = """
CREATE TABLE airport (
  code         TEXT PRIMARY KEY,            -- one-column key
  city         TEXT NOT NULL
);
CREATE TABLE passenger (
  passenger_id INTEGER PRIMARY KEY,
  name         TEXT NOT NULL,
  email        TEXT UNIQUE,                 -- unique, but may be empty
  guardian_id  INTEGER REFERENCES passenger -- points to the same table
);
CREATE TABLE flight (
  airline      TEXT,
  flight_no    INTEGER,
  flight_date  TEXT,
  from_airport TEXT NOT NULL REFERENCES airport,  -- two foreign keys
  to_airport   TEXT NOT NULL REFERENCES airport,  --   to the same table
  PRIMARY KEY (airline, flight_no, flight_date)  -- a key of three columns
);
CREATE TABLE ticket (                       -- a link table
  passenger_id INTEGER REFERENCES passenger,
  airline      TEXT,
  flight_no    INTEGER,
  flight_date  TEXT,
  seat         TEXT NOT NULL,
  price        REAL,
  PRIMARY KEY (passenger_id, airline, flight_no, flight_date),
  UNIQUE (airline, flight_no, flight_date, seat),  -- one person in each seat
  FOREIGN KEY (airline, flight_no, flight_date) REFERENCES flight
);
CREATE INDEX flight_by_date ON flight (flight_date);
"""
# [/tables]
db.executescript(TABLES)

def fill(table, rows):
    db.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(rows[0]))})", rows)

fill("airport", [("AUS", "Austin"), ("DEN", "Denver"), ("IND", "Indianapolis"), ("JFK", "New York")])
fill("passenger", [(1, "Ana", "ana@example.com", None), (2, "Ben", "ben@example.com", None),
                   (3, "Cara", None, 1), (4, "Dan", "dan@example.com", None), (5, "Eve", None, None)])
fill("flight", [("XA", 10, "2026-03-01", "AUS", "DEN"), ("XA", 10, "2026-03-02", "AUS", "DEN"),
                ("XA", 22, "2026-03-02", "DEN", "IND"), ("XB", 10, "2026-03-03", "IND", "JFK")])
fill("ticket", [(1, "XA", 10, "2026-03-01", "4A", 120), (3, "XA", 10, "2026-03-01", "4B", 60),
                (2, "XA", 10, "2026-03-01", "9C", 99), (2, "XA", 22, "2026-03-02", "1A", 80),
                (4, "XA", 22, "2026-03-02", "1B", 75), (4, "XB", 10, "2026-03-03", "7D", 140),
                (5, "XB", 10, "2026-03-03", "7E", 150)])

def table(query):
    return pd.read_sql(query, db)

clear(["Airport", "Passenger", "Flight"])

# [keys]
for statement in (
    # PRIMARY KEY with one column
    "CREATE CONSTRAINT airport_code IF NOT EXISTS FOR (a:Airport) REQUIRE a.code IS UNIQUE",
    "CREATE CONSTRAINT passenger_id IF NOT EXISTS FOR (p:Passenger) REQUIRE p.id IS UNIQUE",
    # UNIQUE. Nodes without an email are allowed, as in SQL
    "CREATE CONSTRAINT passenger_email IF NOT EXISTS FOR (p:Passenger) REQUIRE p.email IS UNIQUE",
    # PRIMARY KEY with three columns
    """CREATE CONSTRAINT flight_key IF NOT EXISTS
       FOR (f:Flight) REQUIRE (f.airline, f.number, f.date) IS UNIQUE""",
    # CREATE INDEX
    "CREATE INDEX flight_by_date IF NOT EXISTS FOR (f:Flight) ON (f.date)",
):
    run(statement)
# [/keys]

# [nodes]
load("""
    UNWIND $rows AS row
    MERGE (a:Airport {code: row.code})
    SET a.city = row.city
""", table("SELECT * FROM airport"))

load("""
    UNWIND $rows AS row
    MERGE (p:Passenger {id: row.passenger_id})
    SET p.name = row.name, p.email = row.email
""", table("SELECT * FROM passenger"))

load("""
    UNWIND $rows AS row
    MERGE (f:Flight {airline: row.airline, number: row.flight_no, date: date(row.flight_date)})
""", table("SELECT * FROM flight"))
# [/nodes]

# [foreign]
load("""
    UNWIND $rows AS row
    MATCH (f:Flight {airline: row.airline, number: row.flight_no, date: date(row.flight_date)})
    MATCH (a:Airport {code: row.from_airport})
    MATCH (b:Airport {code: row.to_airport})
    MERGE (f)-[:DEPARTS_FROM]->(a)
    MERGE (f)-[:ARRIVES_AT]->(b)
""", table("SELECT * FROM flight"))

load("""
    UNWIND $rows AS row
    MATCH (child:Passenger {id: row.passenger_id})
    MATCH (adult:Passenger {id: row.guardian_id})
    MERGE (child)-[:TRAVELS_WITH]->(adult)
""", table("SELECT * FROM passenger WHERE guardian_id IS NOT NULL"))
# [/foreign]

# [link]
load("""
    UNWIND $rows AS row
    MATCH (p:Passenger {id: row.passenger_id})
    MATCH (f:Flight {airline: row.airline, number: row.flight_no, date: date(row.flight_date)})
    MERGE (p)-[t:FLEW_ON]->(f)
    SET t.seat = row.seat, t.price = row.price
""", table("SELECT * FROM ticket"))
# [/link]

# [check]
CHECKS = {
    "passenger rows = nodes": ("SELECT count(*) FROM passenger", "MATCH (n:Passenger) RETURN count(n)"),
    "flight rows = nodes": ("SELECT count(*) FROM flight", "MATCH (n:Flight) RETURN count(n)"),
    "from_airport = DEPARTS_FROM": ("SELECT count(from_airport) FROM flight", "MATCH ()-[r:DEPARTS_FROM]->() RETURN count(r)"),
    "to_airport = ARRIVES_AT": ("SELECT count(to_airport) FROM flight", "MATCH ()-[r:ARRIVES_AT]->() RETURN count(r)"),
    "guardian_id = TRAVELS_WITH": ("SELECT count(guardian_id) FROM passenger", "MATCH ()-[r:TRAVELS_WITH]->() RETURN count(r)"),
    "ticket rows = FLEW_ON": ("SELECT count(*) FROM ticket", "MATCH ()-[r:FLEW_ON]->() RETURN count(r)"),
    "sum of prices": ("SELECT sum(price) FROM ticket", "MATCH ()-[r:FLEW_ON]->() RETURN sum(r.price)"),
}
for name, (sql, cypher) in CHECKS.items():
    a, b = table(sql).iloc[0, 0], run(cypher).iloc[0, 0]
    print(f"{name:30}{a:6.0f}{b:6.0f}  {'ok' if a == b else 'DIFFERENT'}")
# [/check]

# [sql]
SQL = """
WITH RECURSIVE reach(passenger_id, steps) AS (
  SELECT 1, 0
  UNION
  SELECT other.passenger_id, reach.steps + 1
  FROM reach
  JOIN ticket mine  ON mine.passenger_id = reach.passenger_id
  JOIN ticket other ON (other.airline, other.flight_no, other.flight_date)
                     = (mine.airline, mine.flight_no, mine.flight_date)
  WHERE reach.steps < 3
)
SELECT p.name, min(reach.steps) AS flights_away
FROM reach JOIN passenger p USING (passenger_id)
WHERE p.passenger_id <> 1
GROUP BY p.name ORDER BY flights_away, p.name
"""
# [/sql]
# [cypher]
CYPHER = """
MATCH path = (:Passenger {id: 1})-[:FLEW_ON*2..6]-(other:Passenger)
WHERE other.id <> 1
RETURN other.name AS name, min(length(path)) / 2 AS flights_away
ORDER BY flights_away, name
"""
# [/cypher]
a, b = table(SQL), run(CYPHER)
print("\nWho shared a flight with Ana, or with somebody who did?")
print(b.to_string(index=False))
print("SQL gives the same:", a.values.tolist() == b.values.tolist())
