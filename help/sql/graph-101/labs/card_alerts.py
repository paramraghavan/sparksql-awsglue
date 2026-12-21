"""Credit card fraud, at three speeds: in seconds from a stream, each day, and each month from files.
The folder data/cards plays the part of S3 and of Kafka. The company, the people, and the shops are invented.
Deletes its own labels: Card, Holder, Shop, Payment, OnlineDevice, and Alert.
Needs: python -m pip install -r requirements-spark.txt, and Java 17 or newer."""
import json
import os
import shutil
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from graph import clear, run

spark = (SparkSession.builder.master("local[4]").appName("card-alerts")
    .config("spark.jars.packages", "org.neo4j.connectors:spark:6.1.2-s_2.13")
    .config("neo4j.url", os.environ.get("NEO4J_URI", "bolt://localhost:7687"))
    .config("neo4j.authentication.basic.username", "neo4j")
    .config("neo4j.authentication.basic.password", os.environ.get("NEO4J_PASSWORD", "graph101-local"))
    .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
NEO4J = "org.neo4j.spark.DataSource"
LAKE = "data/cards"                                   # at work: s3://your-bucket/cards
PAYMENT = "id STRING, card STRING, shop STRING, amount DOUBLE, at STRING, online BOOLEAN, device STRING"

# ---------------------------------------------------------------- invent two months of payments
def make_files():
    shutil.rmtree(LAKE, ignore_errors=True)
    rng = np.random.default_rng(11)
    cities = [("Boston", 42.36, -71.06), ("Denver", 39.74, -104.99), ("Miami", 25.76, -80.19),
              ("Seattle", 47.61, -122.33), ("Austin", 30.27, -97.74), ("Chicago", 41.88, -87.63)]
    shops = pd.DataFrame([(f"S-{i}", f"Shop {i}", *cities[i % 6]) for i in range(60)],
                         columns=["id", "name", "city", "lat", "lon"])
    shops.loc[[17, 44, 52], "name"] = ["Corner Fuel", "Bargain Phones", "Gift Card Hut"]
    cards = pd.DataFrame({"id": [f"C-{i}" for i in range(2000)], "holder": [f"H-{i}" for i in range(2000)]})
    cards.loc[1501:1504, "holder"] = "H-1500"                     # one person with five cards
    os.makedirs(LAKE); shops.to_parquet(f"{LAKE}/shops.parquet"); cards.to_parquet(f"{LAKE}/cards.parquet")

    rows, disputes = [], []
    def pay(card, shop, amount, at, online=False, device=None, disputed=None):
        rows.append((f"P-{len(rows)}", f"C-{card}", f"S-{shop}", round(float(amount), 2), pd.Timestamp(at), online, device))
        if disputed: disputes.append((rows[-1][0], disputed))
    days = pd.date_range("2026-01-01", "2026-02-28")
    for card in range(2000):                                      # normal life: shops at home, some online
        home = card % 6
        for day in rng.choice(days, 25):
            online = rng.random() < .3
            shop = 1 if rng.random() < .2 else (rng.integers(0, 60) if online else home + 6 * rng.integers(0, 10))
            if shop == 1: online = True                           # shop 1 is a large web shop. Everybody goes there
            if shop == 17 and rng.random() < .8: shop = 23        # Corner Fuel is a small shop
            pay(card, shop, rng.gamma(2, 30), day + pd.Timedelta(minutes=int(rng.integers(480, 1300))), online,
                f"D-{card}" if online else None, ("2026-02-20" if day < pd.Timestamp("2026-02-20") else "2026-02-28") if rng.random() < .001 else None)
    copied = rng.choice(1000, 60, replace=False)                  # Corner Fuel copies 60 cards, and 24 are misused so far
    for n, card in enumerate(copied):
        pay(card, 17, 40, f"2026-02-{3 + n % 5:02} 09:{n % 60:02}")
        if n < 24: pay(card, rng.integers(0, 60), 600, f"2026-02-{18 + n % 8} 23:{n:02}", True, "D-847291", f"2026-02-{19 + n % 8}")
    for n in range(80):                                           # Bargain Phones takes money, and sends nothing
        pay(rng.integers(0, 2000), 44, 250, f"2026-02-{1 + n % 25:02} 12:00", True, None, "2026-02-27" if n % 3 == 0 else None)
    for n in range(24):                                           # six false customers, one computer, one shop
        pay(1900 + n % 6, 52, 480, f"2026-02-{5 + n % 20:02} 20:{n:02}", True, "D-550318")
    for n in range(40):                                           # a library: many people, many shops
        pay(1000 + n % 10, rng.integers(0, 60), 35, f"2026-02-{1 + n % 25:02} 15:{n:02}", True, "D-LIBRARY")
    for n in range(10): pay(1500 + n % 5, 8, 90, f"2026-02-{10 + n} 18:00", True, "D-1500")
    p = pd.DataFrame(rows, columns=["id", "card", "shop", "amount", "at", "online", "device"])
    p["day"] = p["at"].dt.strftime("%Y-%m-%d"); p["at"] = p["at"].dt.strftime("%Y-%m-%dT%H:%M:%S")
    p.to_parquet(f"{LAKE}/payments", partition_cols=["day"], index=False)
    pd.DataFrame(disputes, columns=["payment", "day"]).to_parquet(f"{LAKE}/disputes", partition_cols=["day"], index=False)

    # 1 March: payments arrive in three small files
    def e(i, card, shop, amount, at, online=False, device=None):
        return dict(id=f"L-{i}", card=f"C-{card}", shop=f"S-{shop}", amount=amount, at=f"2026-03-01T{at}:00", online=online, device=device)
    one = [e(1, 7, 13, 42.0, "10:00"), e(2, 7, 19, 18.5, "10:20"),                               # a normal morning
           e(3, 300, 4, 1.0, "10:01", True), e(4, 300, 9, 1.0, "10:02", True), e(5, 300, 22, 1.0, "10:03", True)]
    two = [one[4], e(6, 300, 31, 1.0, "10:04", True), e(7, 300, 35, 1.0, "10:05", True),         # L-5 arrives again
           e(8, 300, 40, 900.0, "10:06", True), e(9, 42, 6, 60.0, "10:00"), e(10, 42, 7, 75.0, "10:40")]
    three = [e(11, 77, 5, 30.0, "11:00"), e(12, 808, 21, 350.0, "11:05", True, "D-847291"),
             e(13, 9, 3, 25.0, "09:00"), e(14, 9, 2, 80.0, "19:00")]                             # a flight, ten hours later
    late = [e(15, 77, 2, 210.0, "11:30")]                          # this card machine was offline. Its payment comes only with the files
    os.makedirs(f"{LAKE}/live")
    for n, batch in enumerate([one, two, three]):
        path = f"{LAKE}/live/{n}.json"
        with open(path, "w") as f: f.writelines(json.dumps(x) + "\n" for x in batch)
        os.utime(path, (1_772_360_000 + n, 1_772_360_000 + n))     # so that Spark reads them in this order
    os.makedirs(f"{LAKE}/payments/day=2026-03-01")
    pd.DataFrame(one + two[1:] + three + late).to_parquet(f"{LAKE}/payments/day=2026-03-01/part-0.parquet", index=False)

# ---------------------------------------------------------------- load
# [load]
def load_payments(payments):
    """Used by the stream AND by the daily job. The id makes it safe to send a payment twice."""
    (payments.dropDuplicates(["id"]).coalesce(1)
        .write.format(NEO4J).mode("append").option("query", """
            MERGE (c:Card {id: event.card})
            MERGE (s:Shop {id: event.shop})
            MERGE (p:Payment {id: event.id})
              ON CREATE SET p.amount = event.amount, p.at = localdatetime(event.at), p.online = event.online
            MERGE (c)-[:MADE]->(p)
            MERGE (p)-[:AT]->(s)
            FOREACH (d IN CASE WHEN event.device IS NULL THEN [] ELSE [event.device] END |
              MERGE (x:OnlineDevice {id: d})
              MERGE (p)-[:ON]->(x))
        """).save())
# [/load]

# ---------------------------------------------------------------- the checks for one payment
# [fast]
TOO_FAST = """
UNWIND $ids AS id
MATCH (p:Payment {id: id})<-[:MADE]-(c:Card)
WITH c, p, COUNT { (c)-[:MADE]->(q:Payment)
                   WHERE p.at - duration('PT10M') <= q.at <= p.at } AS payments
WHERE payments >= 5
RETURN c.id AS about, 'too fast' AS rule, toString(date(p.at)) AS day,
       toString(max(payments)) + ' payments in 10 minutes' AS reason
"""
# [/fast]
# [places]
TWO_PLACES = """
UNWIND $ids AS id
MATCH (s:Shop)<-[:AT]-(p:Payment {id: id})<-[:MADE]-(c:Card)-[:MADE]->(q:Payment)-[:AT]->(t:Shop)
WHERE NOT p.online AND NOT q.online
  AND p.at - duration('PT12H') <= q.at <= p.at + duration('PT12H')
WITH c, p, s, t, abs(duration.inSeconds(q.at, p.at).seconds) / 60 AS minutes,
     toInteger(point.distance(s.place, t.place) / 1000) AS km
WHERE km > 50 + 900 * minutes / 60.0              // farther than a plane can fly in this time
RETURN DISTINCT c.id AS about, 'two places' AS rule, toString(date(p.at)) AS day,
       s.city + ' and ' + t.city + ', ' + km + ' km apart, in ' + minutes + ' minutes' AS reason
"""
# [/places]
# [device]
BAD_DEVICE = """
UNWIND $ids AS id
MATCH (c:Card)-[:MADE]->(p:Payment {id: id})-[:ON]->(d:OnlineDevice)
MATCH (d)<-[:ON]-(bad:Payment)<-[:MADE]-(other:Card)
WHERE bad.disputed_on IS NOT NULL AND other <> c
WITH c, p, count(DISTINCT other) AS victims
WHERE victims >= 2
RETURN c.id AS about, 'bad device' AS rule, toString(date(p.at)) AS day,
       'same device as ' + victims + ' cards with a disputed payment' AS reason
"""
# [/device]

# [save]
SAVE = """
UNWIND $found AS f
MATCH (x:Card|Shop {id: f.about})
MERGE (a:Alert {key: f.about + ' / ' + f.rule + ' / ' + f.day})
  ON CREATE SET a.rule = f.rule, a.reason = f.reason, a.found_by = $found_by, a.status = 'new'
MERGE (a)-[:ABOUT]->(x)
"""

def check(queries, found_by, **params):
    for query in queries:
        found = run(query, **params).to_dict("records")
        run(SAVE, found=found, found_by=found_by)
# [/save]

# ---------------------------------------------------------------- 1. live
# [live]
def on_batch(batch, batch_id):
    load_payments(batch)
    ids = [row.id for row in batch.select("id").distinct().collect()]
    check([TOO_FAST, TWO_PLACES, BAD_DEVICE], "live", ids=ids)

def live():
    payments = (spark.readStream.schema(PAYMENT)
                .option("maxFilesPerTrigger", 1).json(f"{LAKE}/live"))
    (payments.writeStream.foreachBatch(on_batch)
        .option("checkpointLocation", f"{LAKE}/checkpoint")
        .trigger(availableNow=True)                    # the lab stops at the end. At work: processingTime="5 seconds"
        .start().awaitTermination())
# [/live]

# ---------------------------------------------------------------- 2. daily
# [copied]
COPIED_AT = """
MATCH (c:Card)-[:MADE]->(bad:Payment)
WHERE bad.disputed_on >= date($day) - duration('P14D')
WITH c, min(bad.at) AS first_bad
MATCH (c)-[:MADE]->(before:Payment)-[:AT]->(shop:Shop)
WHERE first_bad - duration('P30D') <= before.at < first_bad AND NOT before.online
WITH shop, count(DISTINCT c) AS victims, min(before.at) AS since
WHERE victims >= 5
WITH shop, victims, COUNT { MATCH (shop)<-[:AT]-(p:Payment)<-[:MADE]-(x:Card)
                            WHERE p.at >= since RETURN DISTINCT x } AS all_cards
WHERE victims >= 0.1 * all_cards
RETURN shop.id AS about, 'cards copied here?' AS rule, $day AS day,
       toString(victims) + ' of ' + all_cards + ' cards were misused later' AS reason
"""
# [/copied]

# [risk]
CARDS_AT_RISK = """
MATCH (:Alert {rule: 'cards copied here?'})-[:ABOUT]->(shop:Shop)<-[:AT]-(p:Payment)<-[:MADE]-(c:Card)
WHERE date(p.at) >= date($day) - duration('P30D') AND NOT p.online
  AND NOT EXISTS { (c)-[:MADE]->(bad:Payment) WHERE bad.disputed_on IS NOT NULL }
RETURN shop.name AS shop, count(DISTINCT c) AS cards_to_watch
"""
# [/risk]

# [daily]
def daily(day):
    payments = spark.read.parquet(f"{LAKE}/payments").where(F.col("day") == day).drop("day")
    load_payments(payments)                                    # adds only what the stream missed
    load_disputes(day)
    ids = [row.id for row in payments.select("id").collect()]
    check([TOO_FAST, TWO_PLACES, BAD_DEVICE], "daily", ids=ids)      # the live rules again, with all the data
    check([COPIED_AT], "daily", day=day)
# [/daily]

def load_disputes(until):
    """A dispute: the card holder says 'this wasn't me', or 'I never got it'."""
    (spark.read.parquet(f"{LAKE}/disputes").where(F.col("day") <= until)
        .select("payment", F.col("day").cast("string").alias("day")).coalesce(1)
        .write.format(NEO4J).mode("append").option("query", """
            MATCH (p:Payment {id: event.payment}) SET p.disputed_on = date(event.day)
        """).save())

# ---------------------------------------------------------------- 3. monthly
# [shops]
def shops_with_many_disputes(month):
    """Only counting, so Spark does it alone. No graph is needed."""
    payments = spark.read.parquet(f"{LAKE}/payments").where(F.date_format("day", "yyyy-MM") == month)
    disputes = spark.read.parquet(f"{LAKE}/disputes").select(F.col("payment").alias("id"), F.lit(1).alias("disputed"))
    shops = (payments.join(disputes, "id", "left").groupBy("shop")
             .agg(F.count("*").alias("payments"), F.count("disputed").alias("disputes")))
    total = shops.agg(F.sum("disputes") / F.sum("payments")).first()[0]
    return (shops.where("disputes >= 10").where(F.col("disputes") / F.col("payments") >= 5 * total)
            .select(F.col("shop").alias("about"), F.lit("many disputes").alias("rule"), F.lit(month).alias("day"),
                    F.format_string("%d of %d payments disputed. All shops together: %.1f%%",
                                    "disputes", "payments", F.lit(total * 100)).alias("reason")))
# [/shops]

# [ring]
RING = """
MATCH (d:OnlineDevice)<-[:ON]-(p:Payment)<-[:MADE]-(:Card)<-[:HOLDS]-(h:Holder), (p)-[:AT]->(shop:Shop)
WHERE date($month + '-01') <= date(p.at) < date($month + '-01') + duration('P1M')
WITH d, shop, count(DISTINCT h) AS people, sum(p.amount) AS here
WITH d, collect({shop: shop, people: people, here: here}) AS shops, sum(here) AS total
UNWIND shops AS s
WITH s, total
WHERE s.people >= 4 AND s.here >= 0.8 * total
RETURN s.shop.id AS about, 'one device, many people' AS rule, $month AS day,
       toString(s.people) + ' people use one device, and pay nearly only here' AS reason
"""
# [/ring]

# [monthly]
def monthly(month):
    found = [row.asDict() for row in shops_with_many_disputes(month).collect()]
    run(SAVE, found=found, found_by="monthly")
    check([RING], "monthly", month=month)
# [/monthly]

# ---------------------------------------------------------------- run all
seen = set()
def show(title):
    a = run("MATCH (a:Alert)-[:ABOUT]->(x) RETURN a.key AS key, x.id + coalesce(' ' + x.name, '') AS about, a.rule AS rule, a.reason AS reason ORDER BY key")
    a = a[~a.key.isin(seen)]; seen.update(a.key)
    print(f"\n=== {title}. New alerts: {len(a)}")
    for x in a.itertuples(): print(f"{x.about:<20} {x.rule:<25} {x.reason}")

make_files()
clear(["Alert", "Payment", "OnlineDevice", "Holder", "Card", "Shop"])
for label in ["Card", "Holder", "Shop", "Payment", "OnlineDevice"]:
    run(f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (x:{label}) REQUIRE x.id IS UNIQUE")
run("CREATE CONSTRAINT alert_key IF NOT EXISTS FOR (a:Alert) REQUIRE a.key IS UNIQUE")
run("CREATE INDEX payment_disputed IF NOT EXISTS FOR (p:Payment) ON (p.disputed_on)")
run("UNWIND $r AS r MERGE (s:Shop {id: r.id}) SET s.name = r.name, s.city = r.city, s.place = point({latitude: r.lat, longitude: r.lon})",
    r=pd.read_parquet(f"{LAKE}/shops.parquet").to_dict("records"))
run("UNWIND $r AS r MERGE (h:Holder {id: r.holder}) MERGE (c:Card {id: r.id}) MERGE (h)-[:HOLDS]->(c)",
    r=pd.read_parquet(f"{LAKE}/cards.parquet").to_dict("records"))
load_payments(spark.read.parquet(f"{LAKE}/payments").where("day < '2026-03-01'").drop("day"))
load_disputes("2026-02-28")
print(f"{run('MATCH (p:Payment) RETURN count(p)').iloc[0, 0]:,} payments from January and February are in the graph")

live(); show("1 March, live")
daily("2026-03-01"); show("1 March, at night, from the files")
print(run(CARDS_AT_RISK, day="2026-03-01").to_string(index=False))
monthly("2026-02"); show("February, once a month, from the files")
daily("2026-03-01"); monthly("2026-02"); show("All jobs again")

# ---------------------------------------------------------------- the next morning
# [queue]
QUEUE = """
MATCH (a:Alert {status: 'new'})-[:ABOUT]->(x)
RETURN a.key AS alert, labels(x)[0] AS kind, a.reason AS reason, a.found_by AS found_by
ORDER BY a.found_by, a.key
"""
DECIDE = """
MATCH (a:Alert {key: $alert})
SET a.status = $answer, a.decided_on = date($today), a.decided_by = $who
"""
SCORE = """
MATCH (a:Alert) WHERE a.status IN ['fraud', 'ok']
RETURN a.rule AS rule, count(*) AS decided,
       count(CASE a.status WHEN 'fraud' THEN 1 END) AS fraud
ORDER BY rule
"""
# [/queue]
print("\n=== The next morning: alerts to decide")
print(run(QUEUE)[["alert", "kind", "found_by"]].to_string(index=False))
for alert, answer in [("C-300 / too fast / 2026-03-01", "fraud"), ("C-42 / two places / 2026-03-01", "ok"),
                      ("C-77 / two places / 2026-03-01", "fraud"), ("S-17 / cards copied here? / 2026-03-01", "fraud")]:
    run(DECIDE, alert=alert, answer=answer, today="2026-03-02", who="investigator 7")
print("\n=== After four decisions: how good is each rule?")
print(run(SCORE).to_string(index=False))
print(f"still to decide: {len(run(QUEUE))}")
