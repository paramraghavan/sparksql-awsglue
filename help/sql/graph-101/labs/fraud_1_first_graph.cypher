// Your first graph: six customers. Paste one statement at a time into the Neo4j Browser.
// Or run them all:  python run_cypher.py fraud_1_first_graph.cypher

// ## 0 empty
MATCH (n:Customer|Phone|Device|Address|Email|Account|Merchant) DETACH DELETE n;

// ## 1 create
CREATE (ana:Customer {id: 1, name: 'Ana', joined: date('2025-03-01')})
CREATE (p:Phone {number: '555-0101'})
CREATE (ana)-[:HAS_PHONE]->(p);

// ## 2 merge
UNWIND [
  {id: 2, name: 'Ben',  joined: '2025-03-02', phone: '555-0101', device: 'D7'},
  {id: 3, name: 'Cara', joined: '2025-03-02', phone: '555-0303', device: 'D7'},
  {id: 4, name: 'Dan',  joined: '2021-06-15', phone: '555-0404', device: 'D9'},
  {id: 5, name: 'Eve',  joined: '2019-01-20', phone: '555-0505', device: 'D5'},
  {id: 6, name: 'Finn', joined: '2022-08-08', phone: '555-0505', device: null}
] AS row
MERGE (c:Customer {id: row.id})
  ON CREATE SET c.name = row.name, c.joined = date(row.joined)
MERGE (p:Phone {number: row.phone})
MERGE (c)-[:HAS_PHONE]->(p)
FOREACH (d IN CASE WHEN row.device IS NULL THEN [] ELSE [row.device] END |
  MERGE (dev:Device {id: d})
  MERGE (c)-[:USES_DEVICE]->(dev));

// ## 3 match
MATCH (c:Customer)
WHERE c.joined >= date('2025-01-01')
RETURN c.name AS name, c.joined AS joined
ORDER BY name;

// ## 4 follow
MATCH (c:Customer {name: 'Ana'})-[:HAS_PHONE]->(p:Phone)<-[:HAS_PHONE]-(other:Customer)
RETURN c.name AS customer, p.number AS phone, other.name AS also_used_by;

// ## 5 group
MATCH (p:Phone)<-[:HAS_PHONE]-(c:Customer)
WITH p, count(c) AS customers, collect(c.name) AS names
WHERE customers > 1
RETURN p.number AS phone, customers, names
ORDER BY phone;

// ## 6 optional
MATCH (c:Customer)
OPTIONAL MATCH (c)-[:USES_DEVICE]->(d:Device)
RETURN c.name AS name, d.id AS device
ORDER BY name;

// ## 7 hops
MATCH path = (ana:Customer {name: 'Ana'})-[:HAS_PHONE|USES_DEVICE*1..4]-(other:Customer)
RETURN other.name AS connected_to, length(path) AS steps,
       [n IN nodes(path) | coalesce(n.name, n.number, n.id)] AS how;

// ## 8 set
MATCH (c:Customer {name: 'Cara'})
SET c:ConfirmedFraud, c.confirmed_on = date('2025-03-20')
RETURN c.name AS name, labels(c) AS labels;

// ## 9 exists
MATCH (c:Customer)
WHERE NOT c:ConfirmedFraud
  AND EXISTS { (c)-[:HAS_PHONE|USES_DEVICE*1..4]-(:ConfirmedFraud) }
RETURN c.name AS check_this_customer
ORDER BY check_this_customer;

// ## 10 delete
MATCH (c:Customer {name: 'Finn'})
DETACH DELETE c;

// ## 11 left
MATCH (n)
WHERE n:Customer OR n:Phone OR n:Device
RETURN labels(n)[0] AS label, count(*) AS nodes
ORDER BY label;

// ## 12 clean up
MATCH (n:Customer|Phone|Device) DETACH DELETE n;
