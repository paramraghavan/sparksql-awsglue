# Graph databases 101: the labs

All data is invented. You need Docker, and Python 3.11 or newer.

    docker run -d --name graph101 \
      -p 127.0.0.1:7474:7474 -p 127.0.0.1:7687:7687 \
      -v graph101-data:/data \
      -e NEO4J_AUTH=neo4j/graph101-local \
      -e 'NEO4J_PLUGINS=["apoc","graph-data-science"]' \
      neo4j:2026.11.0

    python3 -m venv .venv
    source .venv/bin/activate          # Windows: .venv\Scripts\activate
    python -m pip install -r requirements.txt

Run them in this order. Use an empty database: the labs create and delete nodes.

| Run | What it does |
|---|---|
| `python why_graph.py` | Why a graph? Three questions in SQL and Cypher, with times. Deletes all `Person` nodes |
| `python tables_or_graph.py` | What changes when a new kind of link arrives? SQL and Cypher. Deletes all `Person` nodes, and what they are linked to |
| `python run_cypher.py fraud_1_first_graph.cypher` | **Start here.** Six customers, and the first Cypher |
| `python run_cypher.py friends.cypher` | Friends of friends: how to count steps. Needs no other lab |
| `python sql_to_cypher.py` | Eight questions in SQL and in Cypher, with the same answers. Needs no other lab |
| `python run_cypher.py load_csv.cypher` | A small CSV file. First put the file into the container, as the guide shows |
| `python stadium_1_make.py` | 63,000 seats and fans |
| `python stadium_2_find.py` | Who sits 5 or 10 seats away? Cypher and SQL, with times |
| `python fraud_2_make_data.py` | Invents a small bank, with fraud hidden in it |
| `python fraud_3_load.py` | Loads it. Safe to run twice |
| `python starter.py` | **For your own project.** Two tables become a graph. Copy it, and change five parts. Needs no other lab |
| `python run_cypher.py fraud_small.cypher` | The seven fraud patterns in a tiny town. Needs no other lab |
| `python run_cypher.py fraud_4_patterns.cypher` | Seven fraud patterns |
| `python run_cypher.py fraud_4_patterns.cypher 5` | Only pattern 5. Works with every `.cypher` file |
| `python convert_1_tables.py` | Tables with every kind of key become a graph. Needs no other lab |
| `python convert_2_big_data.py` | 500,000 rows become 12 nodes and 48 relationships (PySpark) |
| `python fraud_5_score_patterns.py` | How many real cases do the patterns find? |
| `python fraud_6_algorithms.py` | Groups and important accounts |
| `python fraud_7_model.py` | A model with and without facts from the graph |
| `python fraud_8_check_one.py` | Check one payment while the customer waits |
| `python mortgage_alerts.py` | Nightly fraud alerts for a mortgage company: check, alert, decide, learn. Needs no other lab. Deletes its own labels, such as `Loan` and `Person` |
| `python card_alerts.py` | Credit card fraud: live alerts from a stream, then a daily and a monthly check from files (PySpark). Needs no other lab. Deletes its own labels, such as `Card`, `Shop`, and `Payment` |
| `python fraud_9_spark.py` | PySpark to Neo4j and back (install `requirements-spark.txt` and Java 17) |
| `python etl_nightly.py` | A nightly ETL job: files to the graph, checks, and the answer back as a table (PySpark). Needs no other lab. Deletes its own labels, `Shopper` and `Gadget` |
| `python fraud_10_stream.py` | Small batches that keep arriving (PySpark too) |
| `python fraud_11_explain.py` | Facts for a language model (a model is optional) |
| `python slow_and_fast.py` | What makes a query slow |
| `python run_cypher.py cheatsheet.cypher` | The commands you need most |
| `python run_cypher.py lineage.cypher` | Data lineage |
| `python run_cypher.py other_uses.cypher` | Recommendations, access rights, parts, outages |

Remove everything: `docker rm -f graph101` and `docker volume rm graph101-data`.

This is teaching code. Don't use it to decide about real people.
