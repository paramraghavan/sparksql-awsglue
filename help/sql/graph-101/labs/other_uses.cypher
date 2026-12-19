// Four more uses, each with a tiny graph.  python run_cypher.py other_uses.cypher

// ## 0 clean
MATCH (n:Demo) DETACH DELETE n;

// ## 1 create
CREATE (ana:Demo:Shopper {name: 'Ana'}), (ben:Demo:Shopper {name: 'Ben'}), (cara:Demo:Shopper {name: 'Cara'}),
       (tent:Demo:Product {name: 'Tent'}), (lamp:Demo:Product {name: 'Lamp'}), (stove:Demo:Product {name: 'Stove'}),
       (ana)-[:BOUGHT]->(tent), (ben)-[:BOUGHT]->(tent), (ben)-[:BOUGHT]->(lamp),
       (cara)-[:BOUGHT]->(tent), (cara)-[:BOUGHT]->(lamp), (cara)-[:BOUGHT]->(stove),
       (dev:Demo:Group {name: 'Developers'}), (eng:Demo:Group {name: 'Engineering'}), (db:Demo:System {name: 'Payments database'}),
       (eva:Demo:User {name: 'Eva'})-[:MEMBER_OF]->(dev)-[:MEMBER_OF]->(eng)-[:CAN_READ]->(db),
       (bike:Demo:Part {name: 'Bike'})-[:NEEDS {pieces: 2}]->(wheel:Demo:Part {name: 'Wheel'})-[:NEEDS {pieces: 36}]->(spoke:Demo:Part {name: 'Spoke'}),
       (web:Demo:Service {name: 'Web shop'})-[:DEPENDS_ON]->(pay:Demo:Service {name: 'Payments'})-[:DEPENDS_ON]->(auth:Demo:Service {name: 'Login'}),
       (web)-[:DEPENDS_ON]->(auth);

// ## 2 recommend
MATCH (:Shopper {name: 'Ana'})-[:BOUGHT]->(:Product)<-[:BOUGHT]-(other)-[:BOUGHT]->(idea:Product)
WHERE NOT EXISTS { (:Shopper {name: 'Ana'})-[:BOUGHT]->(idea) }
RETURN idea.name AS suggest, count(DISTINCT other) AS bought_by
ORDER BY bought_by DESC;

// ## 3 access
MATCH path = (u:User {name: 'Eva'})-[:MEMBER_OF*0..10]->()-[:CAN_READ]->(s:System)
RETURN s.name AS can_read, [n IN nodes(path) | n.name] AS because;

// ## 4 parts
MATCH path = (:Part {name: 'Bike'})-[:NEEDS*]->(p:Part)
RETURN p.name AS part, reduce(n = 1, r IN relationships(path) | n * r.pieces) AS pieces
ORDER BY pieces;

// ## 5 outage
MATCH (:Service {name: 'Login'})<-[:DEPENDS_ON*1..10]-(s:Service)
RETURN DISTINCT s.name AS stops_working
ORDER BY stops_working;

// ## 6 clean up
MATCH (n:Demo) DETACH DELETE n;
