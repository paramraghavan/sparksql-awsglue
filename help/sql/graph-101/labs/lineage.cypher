// Data lineage: which reports break if this column changes?  python run_cypher.py lineage.cypher

// ## 1 build
MATCH (n:Data|Job) DETACH DELETE n;

// ## 2 create
UNWIND [
  ['s3://raw/payments',   'clean_payments', 'payments_clean'],
  ['s3://raw/customers',  'clean_customers','customers_clean'],
  ['payments_clean',      'daily_totals',   'daily_totals'],
  ['payments_clean',      'fraud_features', 'fraud_features'],
  ['customers_clean',     'fraud_features', 'fraud_features'],
  ['fraud_features',      'score_model',    'fraud_scores'],
  ['fraud_scores',        'alerts_report',  'Alerts dashboard'],
  ['daily_totals',        'finance_report', 'Finance dashboard']
] AS step
MERGE (source:Data {name: step[0]})
MERGE (job:Job {name: step[1]})
MERGE (target:Data {name: step[2]})
MERGE (source)-[:READ_BY]->(job)
MERGE (job)-[:WRITES]->(target);

// ## 3 downstream
MATCH path = (d:Data {name: 's3://raw/customers'})-[:READ_BY|WRITES*1..20]->(hit:Data)
RETURN hit.name AS will_be_affected, length(path) / 2 AS jobs_away
ORDER BY jobs_away;

// ## 4 upstream
MATCH (report:Data {name: 'Alerts dashboard'})<-[:READ_BY|WRITES*1..20]-(source:Data)
WHERE NOT (source)<-[:WRITES]-()
RETURN DISTINCT source.name AS comes_from
ORDER BY comes_from;

// ## 5 last
MATCH (d:Data) WHERE NOT (d)-[:READ_BY]->()
RETURN d.name AS nobody_reads_this
ORDER BY nobody_reads_this;
