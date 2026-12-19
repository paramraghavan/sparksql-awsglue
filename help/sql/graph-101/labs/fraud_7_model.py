"""Do facts from the graph help a model? Train in summer, test in autumn."""
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score
from graph import run

# [table]
PLAIN = """
MATCH (c:Customer)-[:OWNS]->(a:Account)
WHERE c.joined <= $as_of AND (c.fraud_confirmed_on IS NULL OR c.fraud_confirmed_on > $as_of)
CALL (a) { OPTIONAL MATCH (a)-[t:SENT]->() WHERE t.at < $as_of_time
           RETURN count(t) AS n_out, sum(t.amount) AS sum_out, max(t.amount) AS max_out }
CALL (a) { OPTIONAL MATCH (a)<-[t:SENT]-() WHERE t.at < $as_of_time
           RETURN count(t) AS n_in, sum(t.amount) AS sum_in }
RETURN c.id AS id, duration.inDays(c.joined, $as_of).days AS days_customer,
       n_out, sum_out, max_out, n_in, sum_in,
       CASE WHEN c.fraud_confirmed_on <= $as_of + duration('P92D') THEN 1 ELSE 0 END AS fraud_next
"""
# [/table]
# [graph]
GRAPH = """
MATCH (c:Customer) WHERE c.joined <= $as_of
OPTIONAL MATCH (c)-[u1]->(i:Identifier)<-[u2]-(o:Customer)
WHERE u1.first_seen < $as_of_time AND u2.first_seen < $as_of_time
  AND COUNT { (i)<-[u]-() WHERE u.first_seen < $as_of_time } <= 10
WITH c, count(DISTINCT o) AS shares_with,
     count(DISTINCT CASE WHEN abs(duration.inDays(c.joined, o.joined).days) <= 10 THEN o END) AS joined_together,
     count(DISTINCT CASE WHEN o.fraud_confirmed_on <= $as_of THEN o END) AS known_frauds_near,
     count(DISTINCT CASE WHEN date(u1.first_seen) > c.joined THEN i END) AS new_devices
RETURN c.id AS id, shares_with, joined_together, known_frauds_near, new_devices
"""
# [/graph]

def table(day):
    when = dict(as_of=pd.Timestamp(day).date(), as_of_time=(pd.Timestamp(day) + pd.Timedelta(days=1)).to_pydatetime())
    return run(PLAIN, **when).merge(run(GRAPH, **when), on="id", validate="one_to_one")

# [compare]
train, test = table("2025-06-30"), table("2025-09-30")
plain = ["days_customer", "n_out", "sum_out", "max_out", "n_in", "sum_in"]
graph = ["shares_with", "joined_together", "known_frauds_near", "new_devices"]
print(f"train {len(train):,} customers, {train.fraud_next.sum()} frauds   "
      f"test {len(test):,} customers, {test.fraud_next.sum()} frauds")

def report(name, score):
    top = test.assign(score=score).nlargest(100, "score")
    print(f"{name:32} of 100 checks, {top.fraud_next.sum():3} were fraud   "
          f"average precision {average_precision_score(test.fraud_next, score):.2f}")

def model(columns):
    m = HistGradientBoostingClassifier(max_iter=80, learning_rate=0.05, max_leaf_nodes=8, random_state=0)
    return m.fit(train[columns], train.fraud_next).predict_proba(test[columns])[:, 1]

report("rule: known frauds nearby", test.known_frauds_near * 100 + test.joined_together)
report("model without the graph", model(plain))
report("model with the graph", model(plain + graph))
# [/compare]
