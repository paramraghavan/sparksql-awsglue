"""How much work does each query do? PROFILE counts the lookups ("db hits")."""
from graph import driver, run

def work(title, cypher):
    with driver.session(database="neo4j") as s:
        plan = s.run("PROFILE " + cypher).consume().profile
    total, names, todo = 0, [], [plan]
    while todo:
        p = todo.pop(); total += p.get("dbHits", 0); names.append(p["operatorType"].split("@")[0]); todo += p.get("children", [])
    print(f"{title:28}{total:9,} lookups   starts with {names[-1]}")

# [compare]
work("no label", "MATCH (n) WHERE n.id = 3262 RETURN n.name")
work("label, but no index", "MATCH (c:Customer) WHERE c.name = 'Leo Khan' RETURN c.id")
work("a function on the key", "MATCH (c:Customer) WHERE toString(c.id) = '3262' RETURN c.name")
work("label and unique key", "MATCH (c:Customer {id: 3262}) RETURN c.name")
run("CREATE INDEX customer_name IF NOT EXISTS FOR (c:Customer) ON (c.name)")
run("CALL db.awaitIndexes()")
work("name, now with an index", "MATCH (c:Customer) WHERE c.name = 'Leo Khan' RETURN c.id")
run("DROP INDEX customer_name")
# [/compare]
