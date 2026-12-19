"""The same load at a larger scale: PySpark prepares the data and the Neo4j connector writes it.
Needs: pip install pyspark==4.0.1, and Java 17 or newer."""
import os
from pyspark.sql import SparkSession, functions as F

# [session]
spark = (SparkSession.builder.master("local[4]").appName("graph-load")
    .config("spark.jars.packages", "org.neo4j.connectors:spark:6.1.2-s_2.13")
    .config("neo4j.url", os.environ.get("NEO4J_URI", "bolt://localhost:7687"))
    .config("neo4j.authentication.basic.username", "neo4j")
    .config("neo4j.authentication.basic.password", os.environ.get("NEO4J_PASSWORD", "graph101-local"))
    .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
# [/session]

# [summary]
transfers = spark.read.csv("data/transfers.csv", header=True, inferSchema=True)
pairs = (transfers.groupBy("from_id", "to_id")
         .agg(F.count("*").alias("times"), F.round(F.sum("amount"), 2).alias("total"),
              F.max("at").alias("last_at")))
# [/summary]
# [write]
(pairs.coalesce(1).write.format("org.neo4j.spark.DataSource").mode("append")
    .option("query", """
        MATCH (a:Account {id: event.from_id}), (b:Account {id: event.to_id})
        MERGE (a)-[p:PAYS]->(b)
        SET p.times = event.times, p.total = event.total, p.last_at = event.last_at
    """)
    .option("batch.size", "5000").save())
# [/write]
# [read]
risky = (spark.read.format("org.neo4j.spark.DataSource")
    .option("query", """
        MATCH (c:Customer)-[:HAS_PHONE|LIVES_AT|USES_DEVICE]->(i:Identifier)<--(o:Customer)
        WHERE o.fraud_confirmed_on IS NOT NULL AND COUNT { (i)<--() } <= 10
        RETURN c.id AS customer_id, count(DISTINCT o) AS known_frauds_nearby
    """).load())
risky.write.mode("overwrite").parquet("data/feature_known_frauds")
print("PAYS relationships written:", pairs.count())
print("feature rows saved:", spark.read.parquet("data/feature_known_frauds").count())
# [/read]
spark.stop()
