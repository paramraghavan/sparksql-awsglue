"""Events that keep arriving: Spark reads new files and writes small batches to Neo4j.
In real work, change the source from files to Kafka."""
import json
import os
import shutil
from pyspark.sql import SparkSession
from graph import run

for folder in ("data/stream_in", "data/stream_check"):
    shutil.rmtree(folder, ignore_errors=True)
os.makedirs("data/stream_in")
events = [{"id": 900001, "from_id": 11, "to_id": 12, "amount": 50.0, "at": "2026-01-02T10:00:00"},
          {"id": 900002, "from_id": 12, "to_id": 13, "amount": 49.0, "at": "2026-01-02T11:00:00"}]
with open("data/stream_in/one.json", "w") as f:
    f.writelines(json.dumps(e) + "\n" for e in events)
with open("data/stream_in/two.json", "w") as f:            # the second event arrives again
    f.writelines(json.dumps(e) + "\n" for e in [events[1], {**events[1], "id": 900003, "from_id": 13, "to_id": 11}])

spark = (SparkSession.builder.master("local[2]").appName("graph-stream")
    .config("spark.jars.packages", "org.neo4j.connectors:spark:6.1.2-s_2.13")
    .config("neo4j.url", os.environ.get("NEO4J_URI", "bolt://localhost:7687"))
    .config("neo4j.authentication.basic.username", "neo4j")
    .config("neo4j.authentication.basic.password", os.environ.get("NEO4J_PASSWORD", "graph101-local"))
    .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# [stream]
def write_batch(batch, batch_id):
    (batch.dropDuplicates(["id"]).coalesce(1)
        .write.format("org.neo4j.spark.DataSource").mode("append")
        .option("query", """
            MATCH (a:Account {id: event.from_id}), (b:Account {id: event.to_id})
            MERGE (a)-[t:SENT {id: event.id}]->(b)
              ON CREATE SET t.amount = event.amount, t.at = localdatetime(event.at)
        """).save())

stream = (spark.readStream.schema("id LONG, from_id LONG, to_id LONG, amount DOUBLE, at STRING")
    .option("maxFilesPerTrigger", 1).json("data/stream_in")
    .writeStream.foreachBatch(write_batch)
    .option("checkpointLocation", "data/stream_check")
    .trigger(availableNow=True).start())
stream.awaitTermination()
# [/stream]
print(run("MATCH (a)-[t:SENT]->(b) WHERE t.id > 900000 RETURN t.id AS id, a.id AS sender, b.id AS receiver ORDER BY id").to_string(index=False))
run("MATCH ()-[t:SENT]->() WHERE t.id > 900000 DELETE t")     # leave the lab as it was
spark.stop()
