// The Cypher you need most. It runs on the fraud graph (after fraud_3_load.py).
// python run_cypher.py cheatsheet.cypher

// ## read
// the first rows, like SELECT … LIMIT
MATCH (c:Customer)
RETURN c.id, c.name, c.joined
ORDER BY c.joined DESC
LIMIT 5;

// filters: AND, OR, NOT, IN, ranges, text, missing values
MATCH (c:Customer)
WHERE c.joined >= date('2025-06-01')
  AND c.name STARTS WITH 'Ana'
  AND NOT c.id IN [1, 2, 3]
  AND c.fraud_kind IS NULL
RETURN count(*) AS customers;

// a page of results
MATCH (c:Customer) RETURN c.id ORDER BY c.id SKIP 20 LIMIT 10;

// ## group
// GROUP BY is automatic: every column without a total is a group
MATCH (c:Customer)
RETURN c.fraud_kind AS kind, count(*) AS customers
ORDER BY customers DESC;

// HAVING is WITH … WHERE
MATCH (a:Account)-[t:SENT]->()
WITH a, count(t) AS transfers, sum(t.amount) AS total
WHERE transfers > 15
RETURN a.id, transfers, round(total, 2) AS total
ORDER BY transfers DESC LIMIT 5;

// the newest row of each group
MATCH (a:Account)-[t:SENT]->()
WHERE a.id <= 3
WITH a, t ORDER BY t.at DESC
WITH a, collect(t)[0] AS newest
RETURN a.id, newest.amount, newest.at;

// ## paths
// one step, either direction
MATCH (:Customer {id: 133})-[:USES_DEVICE]-(d:Device) RETURN d.value;

// several kinds of relationship, two to four steps
MATCH (c:Customer {id: 133})-[:HAS_PHONE|USES_DEVICE*2..4]-(o:Customer)
RETURN DISTINCT o.id;

// the shortest way between two customers
MATCH path = SHORTEST 1 (a:Customer {id: 133})-[:HAS_PHONE|LIVES_AT|USES_DEVICE]-{1,8}(b:Customer {id: 5818})
RETURN length(path) AS steps, [n IN nodes(path) | coalesce(n.name, n.value)] AS way;

// LEFT JOIN: keep the customer when nothing is found
MATCH (c:Customer) WHERE c.id <= 3
OPTIONAL MATCH (c)-[p:PAID {disputed: true}]->(m:Merchant)
RETURN c.id, count(p) AS disputed;

// ## subqueries
// is there at least one? how many?
MATCH (c:Customer)
WHERE EXISTS { (c)-[:PAID {disputed: true}]->() }
RETURN c.id, COUNT { (c)-[:PAID]->() } AS payments
ORDER BY c.id LIMIT 5;

// a small query for each row
MATCH (c:Customer) WHERE c.id <= 2
CALL (c) {
  MATCH (c)-[p:PAID]->(m:Merchant)
  RETURN m.id AS shop, p.amount AS amount
  ORDER BY amount DESC LIMIT 2
}
RETURN c.id, shop, amount;

// ## write
// add it if it is missing, and change it if it is there
MERGE (n:Note {id: 1})
  ON CREATE SET n.created = date()
  ON MATCH  SET n.seen_again = true
SET n += {text: 'Call the customer', done: false};

// connect two nodes that exist
MATCH (c:Customer {id: 133}), (n:Note {id: 1})
MERGE (c)-[:HAS_NOTE]->(n);

// remove a property, then a node with its relationships
MATCH (n:Note {id: 1}) REMOVE n.done;
MATCH (n:Note) DETACH DELETE n;

// ## lists
// list to rows, and rows to list
UNWIND ['P1', 'P2', 'P2'] AS phone
RETURN collect(DISTINCT phone) AS phones, size(collect(phone)) AS how_many;

// change or filter a list
RETURN [x IN range(1, 5) WHERE x % 2 = 1 | x * 10] AS result;

// if / else
MATCH (c:Customer) WHERE c.id <= 3
RETURN c.id, CASE WHEN c.fraud_kind IS NULL THEN 'ok' ELSE 'fraud' END AS status;

// ## dates
RETURN date('2025-06-01') + duration('P1M') AS a_month_later,
       duration.inDays(date('2025-01-01'), date('2025-06-01')).days AS days_between,
       datetime.truncate('month', datetime('2025-06-17T10:00:00Z')) AS month_start;

// ## schema
CREATE INDEX customer_joined IF NOT EXISTS FOR (c:Customer) ON (c.joined);
CREATE INDEX customer_both IF NOT EXISTS FOR (c:Customer) ON (c.fraud_kind, c.joined);
CREATE CONSTRAINT note_id IF NOT EXISTS FOR (n:Note) REQUIRE n.id IS UNIQUE;
SHOW INDEXES YIELD name, type, labelsOrTypes, properties;
DROP INDEX customer_joined IF EXISTS;
DROP INDEX customer_both IF EXISTS;
DROP CONSTRAINT note_id IF EXISTS;

// ## look around
// what is in this database?
CALL db.schema.visualization();
MATCH (n) RETURN labels(n) AS labels, count(*) AS nodes ORDER BY nodes DESC;
MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS how_many ORDER BY how_many DESC;
// nodes without any link, and the nodes with the most links
MATCH (n) WHERE NOT (n)--() RETURN labels(n) AS labels, count(*) AS alone;
MATCH (n) RETURN labels(n) AS labels, coalesce(n.id, n.value) AS node, COUNT { (n)--() } AS links ORDER BY links DESC LIMIT 5;
// what is running now? stop one with:  TERMINATE TRANSACTION 'its-id'
SHOW TRANSACTIONS YIELD transactionId, currentQuery, elapsedTime;
