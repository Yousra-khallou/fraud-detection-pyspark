"""
detection_rules.py
Regles de detection de fraude.
Chaque regle ajoute une colonne flag (0 ou 1) au DataFrame.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window


# -----------------------------------------
# REGLE 1 : Night Time Check
# Transaction entre 2h et 5h du matin -> suspect
# -----------------------------------------
def rule_night_time(df):
    df = df.withColumn(
        "hour",
        F.hour(F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
    )
    df = df.withColumn(
        "flag_night",
        F.when((F.col("hour") >= 2) & (F.col("hour") <= 5), 1).otherwise(0)
    )
    return df


# -----------------------------------------
# REGLE 2 : Big Amount Check
# Transaction > 2x la moyenne du client -> suspect
# -----------------------------------------
def rule_big_amount(df):
    df = df.withColumn(
        "flag_big_amount",
        F.when(F.col("amount") > F.col("avg_amount") * 2, 1).otherwise(0)
    )
    return df


# -----------------------------------------
# REGLE 3 : Unusual Country Check
# Pays different du pays habituel du client -> suspect
# -----------------------------------------
def rule_unusual_country(df):
    df = df.withColumn(
        "flag_unusual_country",
        F.when(F.col("country") != F.col("usual_country"), 1).otherwise(0)
    )
    return df


# -----------------------------------------
# REGLE 4 : Velocity Check
# Plus de 3 transactions en 5 minutes -> suspect
# Utilise les Window Functions
# -----------------------------------------
def rule_velocity(df):
    df = df.withColumn(
        "timestamp_long",
        F.unix_timestamp(F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
    )

    window = Window.partitionBy("client_id") \
                   .orderBy("timestamp_long") \
                   .rangeBetween(-600, 0)

    df = df.withColumn(
        "nb_txn_10min",
        F.count("transaction_id").over(window)
    )

    df = df.withColumn(
        "flag_velocity",
        F.when(F.col("nb_txn_10min") > 2, 1).otherwise(0)
    )

    return df


# -----------------------------------------
# REGLE 5 : Multi IP Check
# IP differente de l'IP habituelle du client -> suspect
# -----------------------------------------
def rule_multi_ip(df):
    df = df.withColumn(
        "flag_multi_ip",
        F.when(F.col("ip_address") != F.col("usual_ip"), 1).otherwise(0)
    )
    return df