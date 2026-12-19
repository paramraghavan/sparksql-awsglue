"""Check one transfer while the customer waits: facts first, then a decision."""
import sys
import time
from graph import run

# [check]
CHECK = """
MATCH (c:Customer {id: $from_id})-[:OWNS]->(a:Account)
MATCH (payee:Account {id: $to_id})<-[:OWNS]-(p:Customer)
RETURN NOT EXISTS { (a)-[t:SENT]->(payee) WHERE t.at < $now } AS new_payee,
       EXISTS { (c)-[u:USES_DEVICE]->() WHERE $now - duration('P1D') <= u.first_seen <= $now
                AND date(u.first_seen) > c.joined } AS new_device_today,
       coalesce(p.fraud_confirmed_on <= date($now), false) AS payee_is_known_fraud,
       COUNT { MATCH (x)-[t:SENT]->(payee) WHERE $now - duration('P2D') <= t.at < $now RETURN DISTINCT x } AS senders_to_payee_2_days,
       COUNT { MATCH (c)-[:HAS_PHONE|LIVES_AT|USES_DEVICE]->(i:Identifier)<--(o:Customer)
               WHERE o.fraud_confirmed_on <= date($now) AND COUNT { (i)<--() } <= 10
               RETURN DISTINCT o } AS known_frauds_nearby
"""

def decide(facts, amount):
    reasons = []
    if facts.payee_is_known_fraud: reasons.append("the payee is a known fraud")
    if facts.new_device_today and facts.new_payee and amount > 1000: reasons.append("new device, new payee, large amount")
    if facts.known_frauds_nearby >= 2: reasons.append(f"shares details with {facts.known_frauds_nearby} known frauds")
    if facts.senders_to_payee_2_days >= 6: reasons.append("many people paid this account in two days")
    return ("stop and ask" if reasons else "let it pass"), reasons
# [/check]

if __name__ == "__main__":
    # a normal payment, and one minute after a thief signed in
    normal = run("MATCH (a:Account {id: 5})-[t:SENT]->(b) RETURN a.id AS f, b.id AS t, t.at AS at ORDER BY at LIMIT 1").iloc[0]
    theft = run("""MATCH (d:Device {value: 'D-THIEF-3'})<-[u:USES_DEVICE]-(c)-[:OWNS]->(a)-[t:SENT]->(b)
                   WHERE t.at >= u.first_seen AND t.amount > 1000
                   RETURN a.id AS f, b.id AS t, u.first_seen AS at ORDER BY at LIMIT 1""").iloc[0]
    for name, r, amount in (("normal payment", normal, 80), ("after a strange sign-in", theft, 2900)):
        params = dict(from_id=int(r.f), to_id=int(r.t), now=r["at"])
        facts = run(CHECK, **params).iloc[0]
        print(name, "->", *decide(facts, amount))
    if "time" in sys.argv:
        times = []
        for _ in range(200):
            t = time.perf_counter(); run(CHECK, **params); times.append((time.perf_counter() - t) * 1000)
        times.sort(); print(f"middle {times[100]:.1f} ms, 99 of 100 under {times[197]:.1f} ms")
