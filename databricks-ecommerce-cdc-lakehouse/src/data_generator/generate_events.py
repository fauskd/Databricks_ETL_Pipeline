# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Synthetic source-system generator
# MAGIC
# MAGIC Writes one batch of JSON files to the landing volume, simulating three source systems:
# MAGIC
# MAGIC | Feed | Type | What it simulates |
# MAGIC |---|---|---|
# MAGIC | `customers` | CDC (INSERT / UPDATE / DELETE) | CRM: people move city, change tier, close accounts |
# MAGIC | `products` | CDC | Catalogue: price changes, new and discontinued products |
# MAGIC | `orders` | Append-only events | Shop: order lines from web, app and store |
# MAGIC
# MAGIC To make the pipeline earn its keep, every batch also contains **real-world mess**:
# MAGIC duplicates (at-least-once delivery), late-arriving events, out-of-order CDC,
# MAGIC invalid rows, messy formatting, and a new, unexpected column (schema drift).
# MAGIC
# MAGIC Run it several times — each run is a new batch. The first run creates the initial snapshot.

# COMMAND ----------

import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("schema", "ecom_lakehouse")  # noqa: F821
dbutils.widgets.text("orders_per_batch", "2000")  # noqa: F821
dbutils.widgets.text("bad_record_rate", "0.03")  # noqa: F821

catalog = dbutils.widgets.get("catalog")  # noqa: F821
schema = dbutils.widgets.get("schema")  # noqa: F821
ORDERS_PER_BATCH = int(dbutils.widgets.get("orders_per_batch"))  # noqa: F821
BAD_RATE = float(dbutils.widgets.get("bad_record_rate"))  # noqa: F821

LANDING = f"/Volumes/{catalog}/{schema}/landing"
N_CUSTOMERS, N_PRODUCTS = 500, 80
NOW = datetime.now(timezone.utc)
BATCH_ID = NOW.strftime("%Y%m%dT%H%M%S")

CITIES = {
    "DE": ["Berlin", "Munich", "Hamburg", "Erlangen", "Nuremberg", "Cologne"],
    "AT": ["Vienna", "Graz", "Salzburg"],
    "NL": ["Amsterdam", "Rotterdam", "Utrecht"],
    "FR": ["Paris", "Lyon", "Marseille"],
}
CATEGORIES = ["electronics", "books", "home", "sports", "fashion", "toys"]
TIERS = ["bronze", "silver", "gold"]
FIRST = ["Anna", "Lukas", "Mia", "Felix", "Lea", "Jonas", "Sara", "Omar", "Rahim", "Emma", "Noah", "Lina"]
LAST = ["Müller", "Schmidt", "Weber", "Fischer", "Rahman", "Khan", "Dubois", "Jansen", "Wagner", "Becker"]

random.seed()


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def write_jsonl(entity: str, rows: list[dict]) -> None:
    path = f"{LANDING}/{entity}/{entity}_{BATCH_ID}_{uuid.uuid4().hex[:6]}.json"
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"wrote {len(rows):>5} rows -> {path}")


def is_first_run() -> bool:
    folder = f"{LANDING}/customers"
    return not os.path.exists(folder) or len(os.listdir(folder)) == 0


def cust_id(i: int) -> str:
    return f"C{i:05d}"


def prod_id(i: int) -> str:
    return f"P{i:04d}"


def random_customer(i: int, op: str, ts: datetime) -> dict:
    country = random.choice(list(CITIES))
    first, last = random.choice(FIRST), random.choice(LAST)
    return {
        "customer_id": cust_id(i),
        "full_name": f"  {first} {last} ",  # messy whitespace on purpose
        "email": f"{first}.{last}{i}@Example.com",
        "city": random.choice(CITIES[country]).lower(),
        "country": country.lower(),
        "loyalty_tier": random.choice(TIERS),
        "operation": op,
        "event_ts": iso(ts),
    }


# COMMAND ----------

# MAGIC %md ## Customers & products (CDC)

# COMMAND ----------

first_run = is_first_run()
customers, products = [], []

if first_run:
    snapshot_ts = NOW - timedelta(days=30)
    customers = [random_customer(i, "INSERT", snapshot_ts) for i in range(1, N_CUSTOMERS + 1)]
    products = [
        {
            "product_id": prod_id(i),
            "product_name": f"{random.choice(CATEGORIES).title()} item {i}",
            "category": random.choice(CATEGORIES),
            "price": round(random.uniform(5, 400), 2),
            "operation": "INSERT",
            "event_ts": iso(snapshot_ts),
        }
        for i in range(1, N_PRODUCTS + 1)
    ]
else:
    # ~5% of customers change something (moved city / new tier) -> SCD2 history
    for i in random.sample(range(1, N_CUSTOMERS + 1), k=N_CUSTOMERS // 20):
        customers.append(random_customer(i, "UPDATE", NOW - timedelta(minutes=random.randint(0, 120))))

    # A couple of account closures
    for i in random.sample(range(1, N_CUSTOMERS + 1), k=2):
        customers.append({"customer_id": cust_id(i), "operation": "DELETE", "event_ts": iso(NOW)})

    # Out-of-order CDC: an OLDER update arriving after a newer one. sequence_by must ignore it.
    i = random.randint(1, N_CUSTOMERS)
    customers.append(random_customer(i, "UPDATE", NOW - timedelta(minutes=5)))
    customers.append(random_customer(i, "UPDATE", NOW - timedelta(days=2)))

    # Price changes -> SCD1 overwrite
    for i in random.sample(range(1, N_PRODUCTS + 1), k=8):
        products.append(
            {
                "product_id": prod_id(i),
                "product_name": f"Item {i}",
                "category": random.choice(CATEGORIES),
                "price": round(random.uniform(5, 400), 2),
                "operation": "UPDATE",
                "event_ts": iso(NOW),
            }
        )

# Bad CDC rows: missing key, unknown operation, bad email
customers.append({"customer_id": None, "operation": "INSERT", "event_ts": iso(NOW)})
customers.append({**random_customer(1, "UPSERT", NOW), "customer_id": cust_id(1)})
customers.append({**random_customer(2, "UPDATE", NOW), "email": "not-an-email"})

write_jsonl("customers", customers)
write_jsonl("products", products)

# COMMAND ----------

# MAGIC %md ## Orders (append-only, with mess)

# COMMAND ----------


def random_order() -> dict:
    late = random.random() < 0.02  # 2% arrive up to 12 hours late
    ts = NOW - timedelta(minutes=random.randint(0, 360)) - (timedelta(hours=random.randint(1, 12)) if late else timedelta())
    return {
        "order_id": f"O-{uuid.uuid4().hex[:12]}",
        "customer_id": cust_id(random.randint(1, N_CUSTOMERS)),
        "product_id": prod_id(random.randint(1, N_PRODUCTS)),
        "quantity": random.choices([1, 2, 3, 4, 5], weights=[60, 20, 10, 6, 4])[0],
        "unit_price": round(random.uniform(5, 400), 2),
        "channel": random.choice(["web", "app", "store", " Web "]),
        "order_ts": iso(ts),
    }


def corrupt(order: dict) -> dict:
    o = dict(order)
    kind = random.choice(["null_customer", "neg_qty", "bad_channel", "null_ts", "neg_price"])
    if kind == "null_customer":
        o["customer_id"] = None
    elif kind == "neg_qty":
        o["quantity"] = -random.randint(1, 3)
    elif kind == "bad_channel":
        o["channel"] = "fax"
    elif kind == "null_ts":
        o["order_ts"] = None
    else:
        o["unit_price"] = -9.99
    return o


orders = [random_order() for _ in range(ORDERS_PER_BATCH)]
orders = [corrupt(o) if random.random() < BAD_RATE else o for o in orders]

# At-least-once delivery: re-send ~2% of rows
orders += random.sample(orders, k=max(1, ORDERS_PER_BATCH // 50))

# Schema drift: from the 2nd batch on, a new field appears that the inferred schema
# doesn't know -> Auto Loader puts it in _rescued_data instead of failing.
if not first_run:
    for o in random.sample(orders, k=20):
        o["coupon_code"] = random.choice(["BLACKFRIDAY", "WELCOME10", "XMAS"])

random.shuffle(orders)
write_jsonl("orders", orders)

print(f"\nBatch {BATCH_ID} done (first_run={first_run}).")
