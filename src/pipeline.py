"""
pipeline.py
Pipeline principal - applique les 5 regles de detection
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from detection_rules import (
    rule_night_time,
    rule_big_amount,
    rule_unusual_country,
    rule_velocity,
    rule_multi_ip
)

# -----------------------------------------
# Demarrer Spark
# -----------------------------------------
spark = SparkSession.builder \
    .appName("FraudDetectionPipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# -----------------------------------------
# Charger le dataset
# -----------------------------------------
df = spark.read.json("data/transactions_logs.json")
print("Dataset charge : " + str(df.count()) + " transactions")

# -----------------------------------------
# Appliquer les 5 regles
# -----------------------------------------
df = rule_night_time(df)
print("Regle 1 appliquee : Night Time Check")

df = rule_big_amount(df)
print("Regle 2 appliquee : Big Amount Check")

df = rule_unusual_country(df)
print("Regle 3 appliquee : Unusual Country Check")

df = rule_velocity(df)
print("Regle 4 appliquee : Velocity Check")

df = rule_multi_ip(df)
print("Regle 5 appliquee : Multi IP Check")

# -----------------------------------------
# Resume de chaque regle
# -----------------------------------------
print("\n--- RESUME DES FLAGS ---")

for flag in ["flag_night", "flag_big_amount", "flag_unusual_country", "flag_velocity", "flag_multi_ip"]:
    count = df.filter(F.col(flag) == 1).count()
    print(flag + " -> " + str(count) + " transactions suspectes")

# -----------------------------------------
# Apercu des transactions flaggees
# -----------------------------------------
print("\n--- APERCU TRANSACTIONS SUSPECTES ---")
df.filter(
    (F.col("flag_night") == 1) |
    (F.col("flag_big_amount") == 1) |
    (F.col("flag_unusual_country") == 1) |
    (F.col("flag_velocity") == 1) |
    (F.col("flag_multi_ip") == 1)
).select(
    "transaction_id",
    "client_id",
    "timestamp",
    "amount",
    "country",
    "flag_night",
    "flag_big_amount",
    "flag_unusual_country",
    "flag_velocity",
    "flag_multi_ip"
).show(10, truncate=False)

spark.stop()
print("Pipeline termine")