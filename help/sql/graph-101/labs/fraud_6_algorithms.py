"""Graph algorithms: groups and important accounts, with Neo4j Graph Data Science."""
from graph import run
import pandas as pd
pd.set_option("display.width", 120)

for name in ("people", "money"):
    run("CALL gds.graph.drop($name, false) YIELD graphName RETURN graphName", name=name)

# [project]
run("""
MATCH (a:Customer)-->(i:Identifier)<--(b:Customer)
WHERE a.id < b.id AND COUNT { (i)<--() } <= 10       // leave out the student building
RETURN gds.graph.project('people', a, b, {}, {undirectedRelationshipTypes: ['*']})
""")
# [/project]
# [wcc]
print(run("""
CALL gds.wcc.stream('people') YIELD nodeId, componentId
WITH componentId, gds.util.asNode(nodeId) AS c
WITH componentId, count(*) AS people, count(c.fraud_confirmed_on) AS known_frauds,
     max(c.joined) AS newest, min(c.joined) AS oldest
WHERE people >= 5
RETURN people, known_frauds, duration.inDays(oldest, newest).days AS days_between_joining
ORDER BY known_frauds DESC, people DESC LIMIT 5
""").to_string(index=False))
# [/wcc]
# [pagerank]
run("""
MATCH (a:Account)-[t:SENT]->(b:Account)
WITH a, b, sum(t.amount) AS total
RETURN gds.graph.project('money', a, b, {relationshipProperties: {total: total}})
""")
print(run("""
CALL gds.pageRank.stream('money', {relationshipWeightProperty: 'total'}) YIELD nodeId, score
WITH gds.util.asNode(nodeId) AS a, score
RETURN a.id AS account, round(score, 1) AS score,
       COUNT { MATCH (a)<-[:SENT]-(x) RETURN DISTINCT x } AS different_senders
ORDER BY score DESC LIMIT 5
""").to_string(index=False))
# [/pagerank]
