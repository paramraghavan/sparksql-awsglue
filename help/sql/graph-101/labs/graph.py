"""One small helper for all the labs: connect, run Cypher, print a table."""
import os
import pandas as pd
from neo4j import GraphDatabase

# [run]
URI = os.environ.get("NEO4J_URI", "bolt://localhost:7687")
LOGIN = (os.environ.get("NEO4J_USER", "neo4j"), os.environ.get("NEO4J_PASSWORD", "graph101-local"))
driver = GraphDatabase.driver(URI, auth=LOGIN, notifications_min_severity="OFF")

def run(cypher, **params):
    """Run one statement and return the rows as a pandas table."""
    result = driver.execute_query(cypher, parameters_=params, database_="neo4j")
    return pd.DataFrame([r.data() for r in result.records], columns=result.keys)
# [/run]

# [load]
def load(cypher, table, size=5000):
    """Send a pandas table to Cypher in batches. Each batch arrives as $rows."""
    rows = table.astype(object).where(table.notna(), None).to_dict("records")
    for start in range(0, len(rows), size):
        driver.execute_query(cypher, rows=rows[start:start + size], database_="neo4j")
# [/load]

def clear(label_list):
    """Delete only the labels that a lab owns, in small steps."""
    for label in label_list:
        with driver.session(database="neo4j") as s:
            s.run(f"MATCH (n:{label}) CALL (n) {{ DETACH DELETE n }} IN TRANSACTIONS OF 5000 ROWS").consume()

def statements(path):
    """Read a .cypher file: {title: statement}. A title line starts with '// ##'."""
    parts, title = {}, None
    for line in open(path):
        if line.startswith("// ##"):
            title = line[5:].strip(); parts[title] = ""
        elif title:
            parts[title] += line
    return {t: s.strip().rstrip(";") for t, s in parts.items()}
