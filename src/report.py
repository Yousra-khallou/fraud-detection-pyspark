"""
report.py
Calcule le fraud score et sauvegarde le rapport final.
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
    .appName("FraudReport") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# -----------------------------------------
# Charger le dataset
# -----------------------------------------
df = spark.read.json("data/transactions_logs.json")

# -----------------------------------------
# Appliquer les 5 regles
# -----------------------------------------
df = rule_night_time(df)
df = rule_big_amount(df)
df = rule_unusual_country(df)
df = rule_velocity(df)
df = rule_multi_ip(df)

# -----------------------------------------
# Calculer le fraud score (0 a 5)
# -----------------------------------------
df = df.withColumn(
    "fraud_score",
    F.col("flag_night") +
    F.col("flag_big_amount") +
    F.col("flag_unusual_country") +
    F.col("flag_velocity") +
    F.col("flag_multi_ip")
)

# -----------------------------------------
# Niveau de risque selon le score
# -----------------------------------------
df = df.withColumn(
    "risk_level",
    F.when(F.col("fraud_score") == 0, "NORMAL")
     .when(F.col("fraud_score") == 1, "LOW")
     .when(F.col("fraud_score") == 2, "MEDIUM")
     .otherwise("HIGH")
)

# -----------------------------------------
# Distribution des scores
# -----------------------------------------
print("--- DISTRIBUTION DES FRAUD SCORES ---")
df.groupBy("fraud_score", "risk_level") \
  .agg(F.count("*").alias("nb_transactions")) \
  .orderBy("fraud_score") \
  .show()

# -----------------------------------------
# Transactions HIGH RISK
# -----------------------------------------
print("--- TRANSACTIONS HIGH RISK ---")
df.filter(F.col("risk_level") == "HIGH") \
  .select(
      "transaction_id",
      "client_id",
      "timestamp",
      "amount",
      "country",
      "fraud_score",
      "risk_level",
      "flag_night",
      "flag_big_amount",
      "flag_unusual_country",
      "flag_velocity",
      "flag_multi_ip"
  ) \
  .orderBy(F.desc("fraud_score")) \
  .show(20, truncate=False)

# -----------------------------------------
# Sauvegarder via Pandas (compatible Windows)
# -----------------------------------------
df.filter(F.col("fraud_score") >= 1) \
  .select(
      "transaction_id", "client_id", "timestamp",
      "amount", "currency", "country",
      "fraud_score", "risk_level",
      "flag_night", "flag_big_amount", "flag_unusual_country",
      "flag_velocity", "flag_multi_ip", "is_actual_fraud"
  ) \
  .orderBy(F.desc("fraud_score")) \
  .toPandas() \
  .to_csv("output/fraud_report.csv", index=False)

print("Rapport sauvegarde dans output/fraud_report.csv")

# -----------------------------------------
# Validation finale
# -----------------------------------------
print("--- VALIDATION FINALE ---")
print("Comparaison entre nos flags et la vraie fraude :")
df.groupBy("is_actual_fraud", "risk_level") \
  .agg(F.count("*").alias("nb")) \
  .orderBy("is_actual_fraud", "risk_level") \
  .show()

spark.stop()
print("Report termine")