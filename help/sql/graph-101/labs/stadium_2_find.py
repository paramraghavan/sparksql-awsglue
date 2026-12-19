"""Who sits exactly 5 or 10 seats away from me, and wears a Broncos cap? Neo4j and SQL."""
import sqlite3
import time
from graph import driver, run
from stadium_1_make import fans, beside, behind, knows
import pandas as pd

ME = 34 * 900 + 420                                  # row 35, seat 421

# [cypher]
NEAR_ME = """
MATCH path = (me:Seat {id: $me})-[:NEXT_TO*1..10]-(seat:Seat)
WITH seat, min(length(path)) AS away
WHERE away IN [5, 10]
MATCH (seat)<-[:SITS_IN]-(fan:Fan)-[:WEARS_CAP_OF]->(:Team {name: 'Broncos'})
RETURN away, fan.name AS fan, seat.row AS row, seat.number AS seat
ORDER BY away, row, seat
"""
# [/cypher]

# [sql]
RECURSIVE = """
WITH RECURSIVE near(seat_id, away) AS (
    SELECT ?, 0
    UNION                                            -- UNION, not UNION ALL: no seat twice per step
    SELECT n.b, near.away + 1
    FROM near JOIN next_to n ON n.a = near.seat_id
    WHERE near.away < 10
),
closest AS (SELECT seat_id, min(away) AS away FROM near GROUP BY seat_id)
SELECT c.away, f.name, f.row, f.number
FROM closest c JOIN fans f ON f.seat_id = c.seat_id
WHERE c.away IN (5, 10) AND f.cap = 'Broncos'
ORDER BY c.away, f.row, f.number
"""
# [/sql]

# [formula]
FORMULA = """
SELECT abs(row - 35) + abs(number - 421) AS away, name, row, number
FROM fans
WHERE row BETWEEN 25 AND 45 AND number BETWEEN 411 AND 431
  AND abs(row - 35) + abs(number - 421) IN (5, 10) AND cap = 'Broncos'
ORDER BY away, row, number
"""
# [/formula]

# [friends]
CONNECTED = """
MATCH (me:Fan {name: $me}), (other:Fan {name: $other})
MATCH path = SHORTEST 1 (me)-[:KNOWS]-+(other)
RETURN [f IN nodes(path) | f.name] AS chain
"""
# [/friends]

# [friendsql]
CONNECTED_SQL = """
WITH RECURSIVE reach(fan, steps) AS (
    SELECT ?, 0
    UNION
    SELECT k.b, reach.steps + 1
    FROM reach JOIN knows k ON k.a = reach.fan
    WHERE reach.steps < ?
)
SELECT min(steps) FROM reach WHERE fan = ?
"""
# [/friendsql]

def ms(f, times=20):
    f()
    all_times = []
    for _ in range(times):
        t = time.perf_counter(); f(); all_times.append((time.perf_counter() - t) * 1000)
    return sorted(all_times)[times // 2]

if __name__ == "__main__":
    graph = run(NEAR_ME, me=ME)
    print(graph.to_string(index=False))

    sql = sqlite3.connect(":memory:")
    fans.to_sql("fans", sql, index=False)
    pairs = pd.concat([beside, behind])
    both = pd.concat([pairs, pairs.rename(columns={"a": "b", "b": "a"})])
    both.to_sql("next_to", sql, index=False)
    sql.execute("CREATE UNIQUE INDEX f ON fans(seat_id)")
    sql.execute("CREATE INDEX f2 ON fans(row, number)")
    sql.execute("CREATE INDEX n ON next_to(a, b)")
    a = sql.execute(RECURSIVE, (int(ME),)).fetchall(); b = sql.execute(FORMULA).fetchall()
    same = [tuple(r) for r in graph.to_numpy().tolist()] == a == b
    print("\nall three give the same fans:", same)
    print(f"Cypher, follow the seats      {ms(lambda: run(NEAR_ME, me=ME)):6.1f} ms")
    print(f"SQL, recursive query          {ms(lambda: sql.execute(RECURSIVE, (int(ME),)).fetchall()):6.1f} ms")
    print(f"SQL, formula on row and seat  {ms(lambda: sql.execute(FORMULA).fetchall()):6.1f} ms")

    # second question: no formula can help here
    other = 61234
    chain = run(CONNECTED, me=f"Fan {ME}", other=f"Fan {other}").chain[0]
    steps = len(chain) - 1
    print("\nhow am I connected to Fan 61234?", " - ".join(chain))
    friends = pd.concat([knows, knows.rename(columns={"a": "b", "b": "a"})])
    friends.to_sql("knows", sql, index=False); sql.execute("CREATE INDEX k ON knows(a, b)")
    look = lambda: sql.execute(CONNECTED_SQL, (int(ME), steps, other)).fetchall()
    print("SQL finds the same number of steps:", look()[0][0] == steps)
    print(f"Cypher, shortest chain        {ms(lambda: run(CONNECTED, me=f'Fan {ME}', other=f'Fan {other}')):6.1f} ms")
    print(f"SQL, recursive query          {ms(look, 5):6.1f} ms")
