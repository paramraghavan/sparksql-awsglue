"""A nightly ETL job: new rows go from a lake to the graph with PySpark, and an answer comes back as a table.
Runs three times: night 1, night 2, and night 2 again. Deletes its own labels, Shopper and Gadget.
Needs: python -m pip install -r requirements-spark.txt, and Java 17 or newer."""
import os
import shutil
from pyspark.sql import SparkSession, Window, functions as F
from graph import clear, run

# [session]
spark = (SparkSession.builder.master("local[4]").appName("nightly-graph-load")
    .config("spark.jars.packages", "org.neo4j.connectors:spark:6.1.2-s_2.13")
    .config("neo4j.url", os.environ.get("NEO4J_URI", "bolt://localhost:7687"))
    .config("neo4j.authentication.basic.username", "neo4j")
    .config("neo4j.authentication.basic.password", os.environ.get("NEO4J_PASSWORD", "graph101-local"))
    .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
# [/session]
spark.sparkContext.setLogLevel("ERROR")
NEO4J = "org.neo4j.spark.DataSource"

# Two nights of invented files. The second night has the problems that real files have
shutil.rmtree("data/etl", ignore_errors=True)
def save(rows, schema, name, night):
    spark.createDataFrame(rows, schema).coalesce(1).write.parquet(f"data/etl/{name}/night={night}")

SHOPPER = "shopper_id STRING, name STRING, changed_at STRING, op STRING"
LOGIN = "login_id INT, shopper_id STRING, device STRING, day STRING"
save([("C1", "Ana", "2026-03-01 09:00", "I"), ("C2", "Ben", "2026-03-01 09:05", "I"),
      ("C3", "Cara", "2026-03-01 09:10", "I"), ("C4", "Dan", "2026-03-01 09:15", "I")], SHOPPER, "shoppers", "2026-03-01")
save([(1, "C1", "D-1", "2026-03-01"), (2, "C1", "D-1", "2026-03-01"), (3, "C2", "D-2", "2026-03-01"),
      (4, "C3", "D-3", "2026-03-01"), (5, "C4", "D-4", "2026-03-01")], LOGIN, "logins", "2026-03-01")
save([("C2", "Ben", "2026-03-02 08:00", "U"), ("C2", "Benjamin", "2026-03-02 10:00", "U"),     # changed twice
      ("C4", "Dan", "2026-03-02 11:00", "D"),                                                  # deleted
      ("C5", "Eve", "2026-03-02 12:00", "I")], SHOPPER, "shoppers", "2026-03-02")
save([(6, " c2", "d-1", "2026-03-02"), (7, "C1", "D-1", "2026-03-02"), (7, "C1", "D-1", "2026-03-02"),
      (8, "C5", "D-1", "2026-03-02"), (9, "C9", "D-7", "2026-03-02"), (10, "C3", None, "2026-03-02")],
     LOGIN, "logins", "2026-03-02")

# [extract]
def extract(night):
    """Read only the files of one night."""
    shoppers = spark.read.parquet("data/etl/shoppers").where(F.col("night") == night)
    logins = spark.read.parquet("data/etl/logins").where(F.col("night") == night)
    return shoppers, logins
# [/extract]

# [transform]
def clean_logins(df):
    return (df.withColumn("shopper_id", F.upper(F.trim("shopper_id")))     # ' c2' and 'C2' are one shopper
              .withColumn("device", F.upper(F.trim("device")))
              .dropDuplicates(["login_id"]))                               # the same login, sent twice

def latest(shoppers):
    """Several changes in one night: keep only the last one."""
    last = Window.partitionBy("shopper_id").orderBy(F.desc("changed_at"))
    return shoppers.withColumn("rn", F.row_number().over(last)).where("rn = 1").drop("rn")

def links_for(new_logins, night):
    """One row for each shopper and device that we saw tonight, with the totals of all nights so far."""
    pairs = new_logins.select("shopper_id", "device").distinct()
    history = clean_logins(spark.read.parquet("data/etl/logins").where(F.col("night") <= night))
    return (history.join(pairs, ["shopper_id", "device"], "left_semi")
            .groupBy("shopper_id", "device")
            .agg(F.count("*").alias("logins"), F.max("day").alias("last_day")))
# [/transform]

# [load]
def save_nodes(df, label, key):
    """Add what is new, and update what is there. Safe to run twice."""
    (df.write.format(NEO4J).mode("overwrite")
        .option("labels", f":{label}").option("node.keys", key).save())

def save_links(links):
    """SET the totals, never add to them. So a second run gives the same numbers."""
    (links.coalesce(1).write.format(NEO4J).mode("append")        # one task: no deadlocks
        .option("query", """
            MATCH (s:Shopper {shopper_id: event.shopper_id})
            MATCH (g:Gadget {device: event.device})
            MERGE (s)-[u:USES]->(g)
            SET u.logins = event.logins, u.last_day = event.last_day
        """).save())

def remove(deleted):
    (deleted.coalesce(1).write.format(NEO4J).mode("append")
        .option("query", "MATCH (s:Shopper {shopper_id: event.shopper_id}) DETACH DELETE s").save())

def known_shoppers():
    return spark.read.format(NEO4J).option("labels", ":Shopper").load().select("shopper_id")
# [/load]

# [job]
def nightly(night):
    shoppers, logins = extract(night)

    # Nodes first: the links need them
    changes = latest(shoppers)
    save_nodes(changes.where("op <> 'D'").select("shopper_id", "name"), "Shopper", "shopper_id")
    remove(changes.where("op = 'D'").select("shopper_id"))

    # A login without a device, or from a shopper that nobody knows, goes to a table. Don't lose it
    logins = clean_logins(logins)
    good = logins.where("device IS NOT NULL").join(known_shoppers(), "shopper_id", "left_semi")
    bad = logins.join(good, "login_id", "left_anti")
    bad.write.mode("overwrite").parquet(f"data/etl/rejected/night={night}")

    save_nodes(good.select("device").distinct(), "Gadget", "device")
    save_links(links_for(good, night))
    check(night, bad.count())
# [/job]

# [check]
def check(night, rejected):
    """The lake and the graph must give the same numbers."""
    want = (clean_logins(spark.read.parquet("data/etl/logins").where(F.col("night") <= night))
            .where("device IS NOT NULL").join(known_shoppers(), "shopper_id", "left_semi")
            .agg(F.countDistinct("shopper_id", "device").alias("links"), F.count("*").alias("logins")).first())
    have = run("MATCH (:Shopper)-[u:USES]->(:Gadget) RETURN count(u) AS links, sum(u.logins) AS logins").iloc[0]
    print(f"{night}  links {want.links} / {have.links}  logins {want.logins} / {have.logins}  rejected {rejected}")
    if (want.links, want.logins) != (have.links, have.logins):
        raise ValueError("The lake and the graph don't match")
# [/check]

# [back]
def answer_to_lake():
    """Ask the graph, and save the answer as a normal table."""
    shared = (spark.read.format(NEO4J).option("query", """
        MATCH (s:Shopper)-[:USES]->(g:Gadget)<-[:USES]-(other:Shopper)
        RETURN s.shopper_id AS shopper_id, s.name AS name, count(DISTINCT other) AS shares_device_with
    """).load())
    shared.write.mode("overwrite").parquet("data/etl/shared_devices")
# [/back]

clear(["Shopper", "Gadget"])
run("CREATE CONSTRAINT shopper_id IF NOT EXISTS FOR (s:Shopper) REQUIRE s.shopper_id IS UNIQUE")
run("CREATE CONSTRAINT gadget_id IF NOT EXISTS FOR (g:Gadget) REQUIRE g.device IS UNIQUE")
print("night       lake / graph")
for night in ["2026-03-01", "2026-03-02", "2026-03-02"]:          # the last one runs twice
    nightly(night)
answer_to_lake()
print("\nRejected rows:")
spark.read.parquet("data/etl/rejected").select("login_id", "shopper_id", "device").orderBy("login_id").show()
print("The answer, as a table in the lake:")
spark.read.parquet("data/etl/shared_devices").orderBy("shopper_id").show()
spark.stop()
