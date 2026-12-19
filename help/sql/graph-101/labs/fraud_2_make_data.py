"""Invent a small bank: 12,000 customers, their phones, devices, payments, and some fraud.
All names and numbers are made up. Writes CSV files to data/."""
import os
import numpy as np
import pandas as pd

rng = np.random.default_rng(42)
N, START, DAYS = 12_000, pd.Timestamp("2025-01-01"), 365
FIRST = "Ana Ben Cara Dan Eve Finn Gia Hugo Ida Jon Kim Leo Mia Noah Olga Pia Quin Rosa Sam Tess Uma Vic Wes Yara Zoe".split()
LAST = "Adler Brown Cruz Diaz Evans Fox Gupta Hill Ito Jones Khan Lopez Moss Nolan Ortiz Park Reed Silva Tran Wood".split()

customers = pd.DataFrame({"customer_id": np.arange(1, N + 1)})
customers["name"] = [f"{a} {b}" for a, b in zip(rng.choice(FIRST, N), rng.choice(LAST, N))]
joined = START + pd.to_timedelta(rng.integers(-1500, 330, N), unit="D")

used = []                                                  # customer, kind, value, first seen
def use(c, kind, value, day):
    used.append((int(c), kind, value, day))

phone = [f"P{i}" for i in range(N)]
address = [f"A{i}" for i in range(N)]
device = [f"D{i}" for i in range(N)]
cases = []                                                 # customer, kind of fraud, day it was confirmed
free = list(rng.permutation(N))                            # customers without a role yet
take = lambda n: [free.pop() for _ in range(n)]
day = lambda a, b: START + pd.Timedelta(days=int(rng.integers(a, b)))

# [innocent]  people who share things for good reasons
for _ in range(1400):                                      # families: one address, often one phone or tablet
    people = take(int(rng.integers(2, 5)))
    for c in people[1:]:
        address[c] = address[people[0]]
        if rng.random() < .35: phone[c] = phone[people[0]]
        if rng.random() < .30: device[c] = device[people[0]]
for c in take(150): address[c] = "A-DORM"                  # one student building
# [/innocent]

# [rings]  made-up people that share phones, addresses, and devices in a chain
for r in range(60):
    people = take(int(rng.integers(4, 9)))
    begin = day(20, 300)
    for i, c in enumerate(people):
        customers.loc[c, "ring"] = r
        customers.loc[c, "joined_fake"] = begin + pd.Timedelta(days=int(rng.integers(0, 10)))
        if i:
            kind = rng.choice(["phone", "address", "device"])
            if kind == "phone": phone[c] = phone[people[i - 1]]
            if kind == "address": address[c] = address[people[i - 1]]
            if kind == "device": device[c] = device[people[i - 1]]
        if rng.random() < .8:                              # not every fraud is found
            cases.append((c + 1, "made-up identity", begin + pd.Timedelta(days=int(rng.integers(25, 160)))))
# [/rings]
customers["joined"] = pd.Series(joined).where(customers.joined_fake.isna(), customers.joined_fake).dt.normalize()

for c in range(N):
    first = max(customers.joined[c], START - pd.Timedelta(days=1500))
    use(c + 1, "phone", phone[c], first); use(c + 1, "address", address[c], first); use(c + 1, "device", device[c], first)

# ---- transfers between accounts (one account for each customer, same number)
sent = []
def send(a, b, amount, at):
    sent.append((int(a) + 1, int(b) + 1, round(float(amount), 2), at))
moment = lambda: START + pd.Timedelta(minutes=int(rng.integers(0, DAYS * 1440)))
open_at = customers.joined.to_numpy()
a, b = rng.integers(0, N, 60_000), rng.integers(0, N, 60_000)
for x, y, amount in zip(a, b, rng.lognormal(4.2, 1.0, 60_000)):
    at = moment()
    if x != y and at.to_datetime64() > max(open_at[x], open_at[y]): send(x, y, amount, at)

for c in take(40):                                         # landlords and clubs: many senders, innocent
    payers = rng.integers(0, N, 25)
    for m in range(12):
        for q in payers:
            if q != c: send(q, c, rng.normal(700, 50), START + pd.Timedelta(days=30 * m, hours=int(rng.integers(0, 60))))

# [mules]  many senders in two days, then nearly everything leaves at once
for c in take(45):
    begin, total = moment(), 0
    for q in rng.choice(N, int(rng.integers(8, 20)), replace=False):
        if q == c: continue
        amount = rng.uniform(200, 900); total += amount
        send(q, c, amount, begin + pd.Timedelta(minutes=int(rng.integers(0, 2880))))
    out = int(rng.integers(0, N))
    if out != c: send(c, out, total * rng.uniform(.92, .98), begin + pd.Timedelta(hours=48 + int(rng.integers(1, 10))))
    cases.append((c + 1, "money mule", begin + pd.Timedelta(days=int(rng.integers(10, 60)))))
# [/mules]

# [loops]  money that comes back to where it started, a little smaller
for _ in range(25):
    people = take(int(rng.integers(3, 6)))
    at, amount = moment(), rng.uniform(4000, 9500)
    for x, y in zip(people, people[1:] + people[:1]):
        send(x, y, amount, at); amount *= rng.uniform(.95, .99); at += pd.Timedelta(hours=int(rng.integers(2, 20)))
    for c in people: cases.append((c + 1, "money loop", at + pd.Timedelta(days=int(rng.integers(20, 90)))))
# [/loops]

# [takeover]  one strange device signs in to several accounts, then money leaves to a new payee
for k in range(12):
    payee = take(1)[0]
    for c in take(int(rng.integers(3, 7))):
        at = moment()
        use(c + 1, "device", f"D-THIEF-{k}", at)
        send(c, payee, rng.uniform(1500, 6000), at + pd.Timedelta(minutes=int(rng.integers(3, 50))))
        cases.append((c + 1, "account takeover", at + pd.Timedelta(days=int(rng.integers(1, 8)))))
# [/takeover]

# ---- card payments in shops, and one shop where cards were copied
popular = rng.zipf(1.35, 130_000) % 600
pay = pd.DataFrame({"customer_id": rng.integers(1, N + 1, 130_000), "merchant_id": popular + 1,
                    "amount": rng.lognormal(3.3, .8, 130_000).round(2),
                    "at": START + pd.to_timedelta(rng.integers(0, DAYS * 1440, 130_000), unit="min")})
pay["disputed"] = rng.random(len(pay)) < .001
# [copied]  customers who paid at shop 137 in May often see a false payment some weeks later
victims = rng.choice(N, 220, replace=False) + 1
visit = START + pd.Timedelta(days=120) + pd.to_timedelta(rng.integers(0, 31 * 1440, 220), unit="min")
false = rng.random(220) < .45
pay = pd.concat([pay,
    pd.DataFrame({"customer_id": victims, "merchant_id": 137, "amount": rng.uniform(10, 60, 220).round(2), "at": visit, "disputed": False}),
    pd.DataFrame({"customer_id": victims[false], "merchant_id": rng.integers(1, 601, false.sum()), "amount": rng.uniform(200, 900, false.sum()).round(2),
                  "at": visit[false] + pd.to_timedelta(rng.integers(10, 50, false.sum()), unit="D"), "disputed": True})])
# [/copied]

os.makedirs("data", exist_ok=True)
customers[["customer_id", "name", "joined"]].to_csv("data/customers.csv", index=False)
pd.DataFrame(used, columns=["customer_id", "kind", "value", "first_seen"]).to_csv("data/used.csv", index=False)
t = pd.DataFrame(sent, columns=["from_id", "to_id", "amount", "at"]).sort_values("at").reset_index(drop=True)
t = t[t["at"] < START + pd.Timedelta(days=DAYS)]
t.insert(0, "transfer_id", t.index + 1); t.to_csv("data/transfers.csv", index=False)
pay = pay.sort_values("at").reset_index(drop=True); pay.insert(0, "payment_id", pay.index + 1); pay.to_csv("data/card_payments.csv", index=False)
f = pd.DataFrame(cases, columns=["customer_id", "kind", "confirmed_on"]); f["confirmed_on"] = f.confirmed_on.dt.normalize()
f.drop_duplicates("customer_id").to_csv("data/truth_cases.csv", index=False)      # only for checking
f[f.confirmed_on < START + pd.Timedelta(days=DAYS)].drop_duplicates("customer_id").to_csv("data/fraud_cases.csv", index=False)
customers.dropna(subset=["ring"])[["customer_id", "ring"]].astype(int).to_csv("data/truth_rings.csv", index=False)
for name in ("customers", "used", "transfers", "card_payments", "fraud_cases"):
    print(f"{name + '.csv':20}{len(pd.read_csv(f'data/{name}.csv')):8,} rows")
