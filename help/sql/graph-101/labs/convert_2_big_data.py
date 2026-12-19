"""From a large file to a graph: many rows become few nodes and relationships.
Needs: python -m pip install -r requirements-spark.txt, and Java 17 or newer."""
import os
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from graph import clear, run

# 500,000 invented boardings, with the problems that real files have
rng = np.random.default_rng(7)
airports = np.array(["AUS", "DEN", "IND", "JFK", "LAX", "ORD", "SEA", "MIA", "BOS", "ATL", "SFO", "PHX"])
n = 500_000
a = rng.integers(0, 12, n); b = (a + rng.choice([1, 2, 3, 5], n)) % 12
raw = pd.DataFrame({"boarding_id": np.arange(n), "passenger_id": rng.integers(1, 40_001, n),
                    "from_airport": airports[a], "to_airport": airports[b],
                    "day": (pd.Timestamp("2026-01-01") + pd.to_timedelta(rng.integers(0, 90, n), "D")).strftime("%Y-%m-%d")})
raw.loc[::50, "from_airport"] = raw.from_airport[::50].str.lower()       # aus, not AUS
raw.loc[::1000, "to_airport"] = "???"                                    # unknown place
raw = pd.concat([raw, raw.sample(5_000, random_state=1)])                # sent twice
os.makedirs("data", exist_ok=True)
raw.to_parquet("data/boardings.parquet", index=False)

spark = (SparkSession.builder.master("local[4]").appName("big-data-to-graph")
    .config("spark.jars.packages", "org.neo4j.connectors:spark:6.1.2-s_2.13")
    .config("neo4j.url", os.environ.get("NEO4J_URI", "bolt://localhost:7687"))
    .config("neo4j.authentication.basic.username", "neo4j")
    .config("neo4j.authentication.basic.password", os.environ.get("NEO4J_PASSWORD", "graph101-local"))
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
clear(["Airport", "Passenger", "Flight"])

# [clean]
raw = spark.read.parquet("data/boardings.parquet")
rows = (raw.dropDuplicates(["boarding_id"])                          # the same event, sent twice
        .withColumn("from_airport", F.upper(F.trim("from_airport")))    # aus and AUS are one place
        .withColumn("to_airport", F.upper(F.trim("to_airport"))))
good = rows.where("from_airport RLIKE '^[A-Z]{3}$' AND to_airport RLIKE '^[A-Z]{3}$'")
# [/clean]

# [shape]
nodes = (good.select(F.col("from_airport").alias("code"))
         .union(good.select("to_airport")).distinct())
links = (good.groupBy("from_airport", "to_airport")
         .agg(F.count("*").alias("boardings"),
              F.countDistinct("passenger_id").alias("passengers"),
              F.max("day").alias("last_day")))
# [/shape]

run("CREATE CONSTRAINT airport_code IF NOT EXISTS FOR (a:Airport) REQUIRE a.code IS UNIQUE")

# [write]
(nodes.write.format("org.neo4j.spark.DataSource").mode("overwrite")
    .option("labels", ":Airport")
    .option("node.keys", "code").save())                       # MERGE on this key

(links.coalesce(1).write.format("org.neo4j.spark.DataSource").mode("overwrite")
    .option("relationship", "ROUTE")
    .option("relationship.save.strategy", "keys")
    .option("relationship.source.labels", ":Airport").option("relationship.source.save.mode", "Match")
    .option("relationship.source.node.keys", "from_airport:code")      # column : property
    .option("relationship.target.labels", ":Airport").option("relationship.target.save.mode", "Match")
    .option("relationship.target.node.keys", "to_airport:code")
    .option("relationship.properties", "boardings,passengers,last_day").save())
# [/write]

# [check]
print(f"rows in the file        {raw.count():>9,}")
print(f"after duplicates        {rows.count():>9,}")
print(f"rows we can use         {good.count():>9,}")
print(f"nodes in Neo4j          {run('MATCH (a:Airport) RETURN count(a)').iloc[0, 0]:>9,}")
print(f"relationships in Neo4j  {run('MATCH ()-[r:ROUTE]->() RETURN count(r)').iloc[0, 0]:>9,}")
print(f"boardings in Neo4j      {run('MATCH ()-[r:ROUTE]->() RETURN sum(r.boardings)').iloc[0, 0]:>9,}")
# [/check]
flights = run("""MATCH p = SHORTEST 1 (:Airport {code: 'AUS'})-[:ROUTE]->+(:Airport {code: 'PHX'})
                 RETURN length(p) AS flights""").flights[0]
print(f"\nNo direct flight from AUS to PHX. Fewest flights: {flights}")
spark.stop()
