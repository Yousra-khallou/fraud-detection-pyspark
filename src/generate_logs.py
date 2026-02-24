"""
generate_logs.py
Genere un dataset fictif de transactions bancaires
avec des cas de fraude caches dedans.
"""

import json
import random
from datetime import datetime, timedelta

random.seed(42)

# -----------------------------------------
# CONFIG
# -----------------------------------------
NUM_CLIENTS       = 100
NUM_TRANSACTIONS  = 5000
OUTPUT_FILE       = "data/transactions_logs.json"

COUNTRIES     = ["MA", "FR", "US", "ES", "DE", "GB", "IT", "CN", "BR"]
FRAUD_CLIENTS = random.sample(range(1, NUM_CLIENTS + 1), 15)

print("Clients fraudeurs (IDs) : " + str(FRAUD_CLIENTS))

# -----------------------------------------
# HELPERS
# -----------------------------------------
def fake_ip():
    return '.'.join(str(random.randint(1, 254)) for _ in range(4))

def fake_company():
    words = ["Tech", "Solutions", "Global", "Services", "Digital", "Prime", "Smart", "NextGen"]
    return random.choice(words) + " " + random.choice(["Inc", "Corp", "LLC", "Ltd"])

# -----------------------------------------
# PROFILS CLIENTS
# -----------------------------------------
clients = {}
for cid in range(1, NUM_CLIENTS + 1):
    clients[cid] = {
        "usual_country" : random.choice(COUNTRIES[:4]),
        "avg_amount"    : round(random.uniform(50, 500), 2),
        "usual_ip"      : fake_ip(),
    }

# -----------------------------------------
# GENERATION DES TRANSACTIONS
# -----------------------------------------
transactions = []
base_time = datetime(2024, 1, 1, 8, 0, 0)

for i in range(1, NUM_TRANSACTIONS + 1):
    client_id = random.randint(1, NUM_CLIENTS)
    client    = clients[client_id]
    is_fraud  = client_id in FRAUD_CLIENTS and random.random() < 0.25

    offset_hours = random.uniform(0, 90 * 24)
    timestamp    = base_time + timedelta(hours=offset_hours)

    if is_fraud:
        fraud_type = random.choice(["velocity", "big_amount", "unusual_country", "night", "multi_ip"])

        if fraud_type == "velocity":
            # Toutes les transactions velocity du meme client
            # partagent la meme heure de base -> espacees de quelques minutes
            fixed_hour = (client_id * 7) % 700 + 100
            timestamp  = base_time + timedelta(
                hours=fixed_hour,
                minutes=random.randint(0, 3)
            )
            amount  = round(random.uniform(10, client["avg_amount"]), 2)
            country = client["usual_country"]
            ip      = client["usual_ip"]

        elif fraud_type == "big_amount":
            amount  = round(client["avg_amount"] * random.uniform(3, 8), 2)
            country = client["usual_country"]
            ip      = client["usual_ip"]

        elif fraud_type == "unusual_country":
            unusual = [c for c in COUNTRIES if c != client["usual_country"]]
            country = random.choice(unusual)
            amount  = round(random.uniform(50, client["avg_amount"]), 2)
            ip      = client["usual_ip"]

        elif fraud_type == "night":
            timestamp = timestamp.replace(hour=random.randint(2, 4), minute=random.randint(0, 59))
            amount    = round(random.uniform(100, 2000), 2)
            country   = client["usual_country"]
            ip        = client["usual_ip"]

        else:  # multi_ip
            amount  = round(random.uniform(50, client["avg_amount"]), 2)
            country = client["usual_country"]
            ip      = fake_ip()

    else:
        fraud_type = None
        amount     = round(max(1.0, random.gauss(client["avg_amount"], client["avg_amount"] * 0.2)), 2)
        country    = client["usual_country"] if random.random() > 0.05 else random.choice(COUNTRIES)
        ip         = client["usual_ip"] if random.random() > 0.05 else fake_ip()

    transactions.append({
        "transaction_id"  : "TXN" + str(i).zfill(6),
        "client_id"       : "CLIENT_" + str(client_id).zfill(4),
        "timestamp"       : timestamp.strftime("%Y-%m-%d %H:%M:%S"),
        "amount"          : amount,
        "currency"        : "USD",
        "country"         : country,
        "ip_address"      : ip,
        "usual_country"   : client["usual_country"],
        "usual_ip"        : client["usual_ip"],
        "avg_amount"      : client["avg_amount"],
        "merchant"        : fake_company(),
        "status"          : random.choice(["SUCCESS", "SUCCESS", "SUCCESS", "FAILED"]),
        "is_actual_fraud" : is_fraud,
        "fraud_type"      : fraud_type,
    })

# -----------------------------------------
# SAUVEGARDE
# -----------------------------------------
with open(OUTPUT_FILE, "w") as f:
    for txn in transactions:
        f.write(json.dumps(txn) + "\n")

fraud_count = sum(1 for t in transactions if t["is_actual_fraud"])
print(str(NUM_TRANSACTIONS) + " transactions generees -> " + OUTPUT_FILE)
print("Dont " + str(fraud_count) + " transactions frauduleuses reelles (" + str(round(fraud_count / NUM_TRANSACTIONS * 100, 1)) + "%)")