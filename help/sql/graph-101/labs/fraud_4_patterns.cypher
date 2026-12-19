// Seven fraud patterns, from simple to harder.  python run_cypher.py fraud_4_patterns.cypher

// ## 1 shared
MATCH (d:Device)<-[:USES_DEVICE]-(c:Customer)
WITH d, count(c) AS customers
WHERE customers >= 4
RETURN d.value AS device, customers
ORDER BY customers DESC, device
LIMIT 5;

// ## 2 near known fraud
MATCH (bad:Customer)-[:HAS_PHONE|LIVES_AT|USES_DEVICE]->(i:Identifier)
      <-[:HAS_PHONE|LIVES_AT|USES_DEVICE]-(c:Customer)
WHERE bad.fraud_confirmed_on IS NOT NULL
  AND c.fraud_confirmed_on IS NULL
  AND COUNT { (i)<--() } <= 10
RETURN c.id AS customer, c.name AS name,
       count(DISTINCT bad) AS known_frauds, collect(DISTINCT i.value) AS shared
ORDER BY known_frauds DESC, customer
LIMIT 5;

// ## 3 new group
MATCH (c:Customer)
WHERE c.joined >= date('2025-01-01')
MATCH path = (c)-[:HAS_PHONE|LIVES_AT|USES_DEVICE*2..6]-(other:Customer)
WHERE other.joined >= date('2025-01-01')
  AND abs(duration.inDays(c.joined, other.joined).days) <= 10
  AND all(n IN nodes(path) WHERE n:Customer OR COUNT { (n)<--() } <= 10)
WITH c, count(DISTINCT other) + 1 AS people
WHERE people >= 4
RETURN count(c) AS customers_in_new_groups, max(people) AS largest_group;

// ## 4 mule
MATCH (a:Account)-[out:SENT]->(:Account)
WHERE out.amount > 1000
MATCH (from:Account)-[in:SENT]->(a)
WHERE out.at - duration('P3D') <= in.at < out.at
WITH a, out, count(DISTINCT from) AS senders, sum(in.amount) AS came_in
WHERE senders >= 6 AND 0.9 <= out.amount / came_in <= 1.0
RETURN a.id AS account, senders, round(came_in) AS came_in,
       round(out.amount) AS went_out, date(out.at) AS day
ORDER BY senders DESC, account
LIMIT 5;

// ## 5 loop
MATCH path = (a:Account)-[first:SENT]->(b:Account)-[rest:SENT*2..4]->(a)
WHERE first.amount > 3000
  AND all(r IN rest WHERE r.amount > 3000)
WITH a, relationships(path) AS steps
WHERE all(i IN range(1, size(steps) - 1) WHERE
        steps[i].at > steps[i - 1].at
        AND steps[i].at < steps[i - 1].at + duration('P2D')
        AND 0.9 <= steps[i].amount / steps[i - 1].amount <= 1.0)
RETURN [s IN steps | startNode(s).id] + a.id AS accounts,
       [s IN steps | round(s.amount)] AS amounts
ORDER BY accounts
LIMIT 5;

// ## 6 shop
MATCH (c:Customer)-[bad:PAID {disputed: true}]->(:Merchant)
MATCH (c)-[before:PAID]->(shop:Merchant)
WHERE bad.at - duration('P60D') <= before.at < bad.at AND NOT before.disputed
WITH shop, count(DISTINCT c) AS victims
WITH shop, victims, COUNT { MATCH (shop)<-[:PAID]-(x:Customer) RETURN DISTINCT x } AS all_customers
WHERE victims >= 5
RETURN shop.id AS shop, victims, all_customers,
       round(100.0 * victims / all_customers, 1) AS percent
ORDER BY percent DESC
LIMIT 4;

// ## 7 takeover
MATCH (c:Customer)-[u:USES_DEVICE]->(d:Device)
WHERE date(u.first_seen) > c.joined
MATCH (c)-[:OWNS]->(:Account)-[t:SENT]->(payee:Account)
WHERE u.first_seen <= t.at <= u.first_seen + duration('PT1H') AND t.amount > 1000
WITH d, payee, collect(DISTINCT c.id) AS customers, round(sum(t.amount)) AS money
RETURN d.value AS new_device, size(customers) AS customers, money, payee.id AS paid_to
ORDER BY customers DESC, money DESC
LIMIT 5;
