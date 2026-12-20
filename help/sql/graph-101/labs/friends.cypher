// Who knows whom? How many steps to follow, and what can surprise you. Needs no other lab.
// python run_cypher.py friends.cypher

// ## 1 make
UNWIND [['Ana', 'Ben'], ['Ana', 'Eve'], ['Ben', 'Cara'], ['Eve', 'Cara'], ['Cara', 'Dan'], ['Cara', 'Ana']] AS pair
MERGE (a:Person {name: pair[0]})
MERGE (b:Person {name: pair[1]})
MERGE (a)-[:KNOWS]->(b);
MERGE (:Person {name: 'Gus'});

// ## 2 every way
MATCH way = (:Person {name: 'Ana'})-[:KNOWS*2..3]->(p:Person)
RETURN [n IN nodes(way) | n.name] AS way
ORDER BY size(way), way;

// ## 3 new people
MATCH way = (ana:Person {name: 'Ana'})-[:KNOWS*2..3]->(p:Person)
WHERE p <> ana
  AND NOT EXISTS { (ana)-[:KNOWS]->(p) }
RETURN p.name AS maybe_you_know, min(length(way)) AS steps
ORDER BY steps;

// ## 4 one match
MATCH (a:Person {name: 'Ben'})-[:KNOWS]->(x)<-[:KNOWS]-(b)
RETURN x.name AS both_know, b.name AS other;

// ## 5 two matches
MATCH (a:Person {name: 'Ben'})-[:KNOWS]->(x)
MATCH (x)<-[:KNOWS]-(b)
RETURN x.name AS both_know, b.name AS other
ORDER BY other;

// ## 6 alone
MATCH (p:Person)
WHERE NOT (p)--()
RETURN p.name AS knows_nobody;

// ## 7 clean up
MATCH (p:Person) DETACH DELETE p;
