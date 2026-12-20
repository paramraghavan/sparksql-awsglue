// The seven fraud patterns in a tiny town. All people are invented. Needs no other lab.
// Run all:  python run_cypher.py fraud_small.cypher     Uses only Person, Thing, and Shop nodes, and removes them at the end.

// ## 0 town
MATCH (n:Person|Thing|Shop) DETACH DELETE n;
// A Thing is a phone, an address, or a device. Days are numbers: day 1, day 2, ...
UNWIND [
  ['Ana',  'tablet'],    ['Ben',  'tablet'],   ['Cara', 'tablet'],  ['Dan', 'tablet'],
  ['Eve',  'phone 1'],   ['Finn', 'phone 1'],
  ['Gus',  'phone 2'],   ['Hana', 'phone 2'],
  ['Hana', 'address 3'], ['Ivan', 'address 3'],
  ['Ivan', 'laptop 4'],  ['Jon',  'laptop 4']
] AS row
MERGE (p:Person {name: row[0]})
MERGE (t:Thing {name: row[1]})
CREATE (p)-[:USES {since: 1}]->(t);
MATCH (eve:Person {name: 'Eve'}) SET eve.known_fraud = true;
UNWIND [
  ['Kim', 'Noa', 500, 5],   ['Leo', 'Noa', 400, 5],   ['Mia', 'Noa', 600, 6],   ['Noa', 'Olga', 1450, 6],
  ['Ana', 'Lena', 500, 1],  ['Ben', 'Lena', 500, 1],  ['Cara', 'Lena', 500, 1], ['Lena', 'Dan', 200, 9],
  ['Pia', 'Quin', 1000, 1], ['Quin', 'Rob', 970, 2],  ['Rob', 'Pia', 940, 3],
  ['Wes', 'Yan', 2000, 30], ['Xia', 'Yan', 1800, 30]
] AS row
MERGE (a:Person {name: row[0]})
MERGE (b:Person {name: row[1]})
CREATE (a)-[:SENT {amount: row[2], day: row[3]}]->(b);
UNWIND [
  ['Sam', 'Cafe', 3, false],   ['Tess', 'Cafe', 4, false],   ['Uma', 'Cafe', 5, false],
  ['Sam', 'Market', 2, false], ['Tess', 'Market', 2, false], ['Uma', 'Market', 2, false],
  ['Ana', 'Market', 2, false], ['Ben', 'Market', 2, false],  ['Cara', 'Market', 2, false],
  ['Sam', 'Web A', 20, true],  ['Tess', 'Web B', 21, true],  ['Uma', 'Web C', 22, true]
] AS row
MERGE (p:Person {name: row[0]})
MERGE (s:Shop {name: row[1]})
CREATE (p)-[:BOUGHT_AT {day: row[2], disputed: row[3]}]->(s);
UNWIND [['Wes', 'phone 5', 1], ['Xia', 'phone 6', 1], ['Wes', 'laptop 9', 30], ['Xia', 'laptop 9', 30]] AS row
MATCH (p:Person {name: row[0]})
SET p.joined = 1
MERGE (t:Thing {name: row[1]})
CREATE (p)-[:USES {since: row[2]}]->(t);

// ## 1 star
MATCH (p:Person)-[:USES]->(t:Thing)
WITH t, collect(p.name) AS people
WHERE size(people) >= 3
RETURN t.name AS thing, people;

// ## 2 neighbor
MATCH (bad:Person {known_fraud: true})-[:USES]->(t:Thing)<-[:USES]-(p:Person)
RETURN p.name AS check_this_person, t.name AS shared, bad.name AS known_fraud;

// ## 3 chain
MATCH (gus:Person {name: 'Gus'})-[:USES*2..6]-(other:Person)
RETURN collect(DISTINCT other.name) AS same_group_as_gus;

// ## 4 mule
MATCH (from:Person)-[in:SENT]->(p:Person)-[out:SENT]->(to:Person)
WHERE in.day <= out.day
WITH p, out, to, count(from) AS senders, sum(in.amount) AS came_in
WHERE senders >= 3
  AND out.amount >= 0.9 * came_in
RETURN p.name AS mule, senders, came_in,
       out.amount AS went_out, to.name AS paid_to;

// ## 5 loop
MATCH (a:Person)-[s1:SENT]->(b:Person)-[s2:SENT]->(c:Person)-[s3:SENT]->(a)
WHERE s1.day < s2.day < s3.day
RETURN [a.name, b.name, c.name, a.name] AS loop,
       [s1.amount, s2.amount, s3.amount] AS amounts;

// ## 6 common shop
MATCH (p:Person)-[bad:BOUGHT_AT {disputed: true}]->(:Shop)
MATCH (p)-[before:BOUGHT_AT {disputed: false}]->(shop:Shop)
WHERE before.day < bad.day
WITH shop, count(DISTINCT p) AS victims
RETURN shop.name AS shop, victims, COUNT { (shop)<-[:BOUGHT_AT]-() } AS customers
ORDER BY customers;

// ## 7 takeover
MATCH (p:Person)-[u:USES]->(t:Thing)
WHERE u.since > p.joined
MATCH (p)-[s:SENT]->(payee:Person)
WHERE s.day = u.since
RETURN t.name AS new_device, collect(p.name) AS people,
       sum(s.amount) AS money, payee.name AS paid_to;

// ## 8 clean up
MATCH (n:Person|Thing|Shop) DETACH DELETE n;
