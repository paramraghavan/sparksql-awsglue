"""An invented stadium: 70 rows in circles, 900 seats in each row, 63,000 fans."""
import numpy as np
import pandas as pd
from graph import run, load, clear

ROWS, SEATS = 70, 900
rng = np.random.default_rng(7)
row, seat = np.divmod(np.arange(ROWS * SEATS), SEATS)
fans = pd.DataFrame({"seat_id": row * SEATS + seat, "row": row + 1, "number": seat + 1})
fans["name"] = "Fan " + fans.seat_id.astype(str)
fans["cap"] = rng.choice(["Broncos", "Colts", "Chiefs", "none"], len(fans), p=[.08, .22, .10, .60])

# who sits beside whom: the next seat in the circle, and the seat behind
beside = pd.DataFrame({"a": fans.seat_id, "b": row * SEATS + (seat + 1) % SEATS})
behind = pd.DataFrame({"a": fans.seat_id[:-SEATS], "b": fans.seat_id[SEATS:].to_numpy()})

# who knows whom: about ten friends each, sitting anywhere in the stadium
knows = pd.DataFrame(rng.integers(0, len(fans), (len(fans) * 5, 2)), columns=["a", "b"])
knows = knows[knows.a < knows.b].drop_duplicates()
more = pd.DataFrame(rng.integers(0, len(fans), (len(fans) * 5, 2)), columns=["a", "b"])
knows = pd.concat([knows, more[more.a < more.b]]).drop_duplicates()

if __name__ == "__main__":
    clear(["Seat", "Fan", "Team"])
    run("CREATE CONSTRAINT seat_id IF NOT EXISTS FOR (s:Seat) REQUIRE s.id IS UNIQUE")
    run("CREATE CONSTRAINT fan_name IF NOT EXISTS FOR (f:Fan) REQUIRE f.name IS UNIQUE")
    run("CREATE CONSTRAINT team_name IF NOT EXISTS FOR (t:Team) REQUIRE t.name IS UNIQUE")
    # [load]
    load("""
    UNWIND $rows AS r
    CREATE (s:Seat {id: r.seat_id, row: r.row, number: r.number})
    CREATE (f:Fan {name: r.name})-[:SITS_IN]->(s)
    """, fans)
    load("""
    UNWIND $rows AS r
    MATCH (f:Fan)-[:SITS_IN]->(:Seat {id: r.seat_id})
    MERGE (t:Team {name: r.cap})
    CREATE (f)-[:WEARS_CAP_OF]->(t)
    """, fans[fans.cap != "none"])
    load("""
    UNWIND $rows AS r
    MATCH (a:Seat {id: r.a}), (b:Seat {id: r.b})
    CREATE (a)-[:NEXT_TO]->(b)
    """, pd.concat([beside, behind]))
    # [/load]
    load("""
    UNWIND $rows AS r
    MATCH (a:Fan {name: 'Fan ' + r.a}), (b:Fan {name: 'Fan ' + r.b})
    CREATE (a)-[:KNOWS]->(b)
    """, knows)
    print(run("MATCH (n:Seat|Fan|Team) RETURN labels(n)[0] AS label, count(*) AS nodes ORDER BY label"))
    print(run("MATCH (:Seat|Fan|Team)-[r]->() RETURN type(r) AS relationship, count(*) AS how_many ORDER BY how_many"))
