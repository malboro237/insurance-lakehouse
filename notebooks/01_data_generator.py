# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Générateur de données assurance
# MAGIC
# MAGIC Chaque exécution produit **un nouveau lot** de fichiers dans le volume `landing`, comme si les systèmes sources les envoyaient :
# MAGIC
# MAGIC | Source | Format | Contenu |
# MAGIC |---|---|---|
# MAGIC | `brokers/` | CSV | Courtiers (lot 1, puis quelques nouveaux) |
# MAGIC | `customers/` | JSON lines | Clients : créations et modifications (CDC) |
# MAGIC | `contracts/` | JSON lines | Contrats : créations, modifications, résiliations (CDC) |
# MAGIC | `claims/` | JSON lines | Sinistres : nouveaux, doublons, retards, lignes invalides |
# MAGIC
# MAGIC Les pièges glissés exprès :
# MAGIC - **CDC** : colonne `op` (`INSERT`, `UPDATE`, `DELETE`) et `updated_at` sur clients et contrats.
# MAGIC - **Doublons** : environ 5 % des sinistres d'un lot sont renvoyés à l'identique.
# MAGIC - **Données en retard** : environ 10 % des sinistres ont un `event_time` de plusieurs jours en arrière.
# MAGIC - **Lignes invalides** : montant négatif, `contract_id` vide ou contrat inconnu.
# MAGIC - **Schema evolution** : à partir du lot 3, les sinistres ont une nouvelle colonne `channel`.
# MAGIC
# MAGIC L'état (les ids déjà créés) est gardé dans `landing/_generator_state.json`, pour que les lots suivants modifient des entités existantes.

# COMMAND ----------

import json, csv, os, random
from datetime import datetime, timedelta, timezone

try:
    dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0], "Catalog")
    dbutils.widgets.text("reset", "false", "Reset (true = repartir de zéro)")
    CATALOG = dbutils.widgets.get("catalog")
    RESET = dbutils.widgets.get("reset").lower() == "true"
    LANDING = f"/Volumes/{CATALOG}/bronze/landing"
except NameError:  # exécution hors Databricks (tests locaux)
    LANDING = os.environ.get("LANDING", "/tmp/landing")
    RESET = os.environ.get("RESET", "false") == "true"

STATE_FILE = f"{LANDING}/_generator_state.json"

# COMMAND ----------

PRODUCTS = {"AUTO": (400, 1500), "HOME": (200, 900), "HEALTH": (800, 3000), "LIFE": (300, 2500)}
COUNTRIES = ["LU", "LU", "LU", "BE", "FR", "DE"]
FIRST = ["Marie", "Luc", "Sofia", "Paul", "Amina", "Jean", "Lea", "Omar", "Nina", "Tom", "Ines", "Hugo"]
LAST = ["Schmit", "Muller", "Weber", "Hoffmann", "Dupont", "Martin", "Diallo", "Rossi", "Klein", "Wagner"]
REGIONS = ["Centre", "Nord", "Sud", "Est", "Ouest"]
CLAIM_STATUS = ["OPEN", "IN_REVIEW", "SETTLED", "REJECTED"]


def load_state():
    if RESET or not os.path.exists(STATE_FILE):
        return {"batch": 0, "brokers": [], "customers": {}, "contracts": {}, "claims": [], "next": {"cus": 1, "brk": 1, "ctr": 1, "clm": 1}}
    with open(STATE_FILE) as f:
        return json.load(f)


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)


def new_id(state, kind, prefix):
    n = state["next"][kind]
    state["next"][kind] += 1
    return f"{prefix}{n:06d}"


def ts(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def iban():
    return "LU" + "".join(random.choice("0123456789") for _ in range(18))

# COMMAND ----------

def gen_batch(state):
    state["batch"] += 1
    b = state["batch"]
    random.seed(1000 + b)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    first = b == 1
    out = {"brokers": [], "customers": [], "contracts": [], "claims": []}

    # Brokers (CSV) : 30 au lot 1, puis 0 à 2 nouveaux
    for _ in range(30 if first else random.randint(0, 2)):
        bid = new_id(state, "brk", "BRK")
        state["brokers"].append(bid)
        out["brokers"].append({"broker_id": bid, "name": f"Courtage {random.choice(LAST)} {bid[-3:]}",
                               "region": random.choice(REGIONS), "updated_at": ts(now)})

    # Customers : créations + modifications
    for _ in range(400 if first else random.randint(20, 40)):
        cid = new_id(state, "cus", "CUS")
        fn, ln = random.choice(FIRST), random.choice(LAST)
        rec = {"customer_id": cid, "first_name": fn, "last_name": ln,
               "email": f"{fn}.{ln}{cid[-4:]}@mail.test".lower(), "iban": iban(),
               "country": random.choice(COUNTRIES), "birth_date": f"{random.randint(1950, 2004)}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"}
        state["customers"][cid] = rec
        out["customers"].append({**rec, "op": "INSERT", "updated_at": ts(now)})
    if not first:
        for cid in random.sample(list(state["customers"]), k=min(15, len(state["customers"]))):
            rec = state["customers"][cid]
            rec["email"] = f"{rec['first_name']}.{rec['last_name']}.{b}@newmail.test".lower()
            out["customers"].append({**rec, "op": "UPDATE", "updated_at": ts(now)})

    # Contracts : créations, modifications de prime, résiliations (DELETE)
    active = [c for c, r in state["contracts"].items() if r["status"] == "ACTIVE"]
    for _ in range(600 if first else random.randint(30, 60)):
        ctr = new_id(state, "ctr", "CTR")
        product = random.choice(list(PRODUCTS))
        rec = {"contract_id": ctr, "customer_id": random.choice(list(state["customers"])),
               "broker_id": random.choice(state["brokers"]), "product": product,
               "premium": round(random.uniform(*PRODUCTS[product]), 2),
               "start_date": (now - timedelta(days=random.randint(0, 900))).strftime("%Y-%m-%d"), "status": "ACTIVE"}
        state["contracts"][ctr] = rec
        out["contracts"].append({**rec, "op": "INSERT", "updated_at": ts(now)})
    if not first:
        for ctr in random.sample(active, k=min(25, len(active))):
            rec = state["contracts"][ctr]
            rec["premium"] = round(rec["premium"] * random.uniform(1.01, 1.08), 2)
            out["contracts"].append({**rec, "op": "UPDATE", "updated_at": ts(now - timedelta(minutes=random.randint(1, 50)))})
        for ctr in random.sample(active, k=min(5, len(active))):
            rec = state["contracts"][ctr]
            rec["status"] = "CANCELLED"
            out["contracts"].append({**rec, "op": "DELETE", "updated_at": ts(now)})

    # Claims : nouveaux sinistres + pièges
    valid_ctr = [c for c, r in state["contracts"].items() if r["status"] == "ACTIVE"]
    new_claims = []
    for _ in range(250 if first else random.randint(80, 150)):
        clm = new_id(state, "clm", "CLM")
        late = random.random() < 0.10
        event = now - timedelta(days=random.randint(3, 10) if late else 0, hours=random.randint(0, 23))
        rec = {"claim_id": clm, "contract_id": random.choice(valid_ctr),
               "claim_date": event.strftime("%Y-%m-%d"), "event_time": ts(event),
               "amount": round(random.lognormvariate(7, 1), 2), "status": random.choice(CLAIM_STATUS)}
        if b >= 3:  # schema evolution
            rec["channel"] = random.choice(["web", "agent", "phone"])
        new_claims.append(rec)
    # lignes invalides (~3 %)
    for rec in random.sample(new_claims, k=max(1, len(new_claims) // 33)):
        rec.update(random.choice([{"amount": -abs(rec["amount"])}, {"contract_id": None}, {"contract_id": "CTR999999"}]))
    # doublons (~5 %)
    dups = [dict(r) for r in random.sample(new_claims, k=max(1, len(new_claims) // 20))]
    out["claims"] = new_claims + dups
    random.shuffle(out["claims"])
    state["claims"].extend(r["claim_id"] for r in new_claims)
    return b, out

# COMMAND ----------

def write_batch(b, out):
    written = {}
    for source, rows in out.items():
        if not rows:
            continue
        folder = f"{LANDING}/{source}"
        os.makedirs(folder, exist_ok=True)
        if source == "brokers":
            path = f"{folder}/brokers_batch_{b:04d}.csv"
            with open(path, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]))
                w.writeheader()
                w.writerows(rows)
        else:
            path = f"{folder}/{source}_batch_{b:04d}.json"
            with open(path, "w") as f:
                for r in rows:
                    f.write(json.dumps(r) + "\n")
        written[source] = (path, len(rows))
    return written


os.makedirs(LANDING, exist_ok=True)
state = load_state()
batch, out = gen_batch(state)
written = write_batch(batch, out)
save_state(state)

print(f"Lot {batch} écrit dans {LANDING}")
for source, (path, n) in written.items():
    print(f"  {source:<10} {n:>5} lignes -> {path}")
