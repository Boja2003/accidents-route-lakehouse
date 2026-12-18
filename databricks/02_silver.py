# Databricks notebook source
# MAGIC %md
# MAGIC # Etape 5: couche silver: nettoyage et typage

# COMMAND ----------

# Notebook 02_silver
from pyspark.sql import functions as F
dbutils.widgets.text("annee", "2023")
ANNEE = int(dbutils.widgets.get("annee"))
def nettoyer(col):
    """Supprime les espaces et transforme les valeurs sentinelles en NULL."""
    c = F.trim(F.col(col))
    return F.when(c.isin("-1", "", "N/A"), None).otherwise(c)

def en_entier(c):
    """Convertit en entier SEULEMENT si la valeur est numérique.
    Toute autre valeur (ex. '#VALEURMULTI') devient NULL au lieu de faire planter le job."""
    return F.when(c.rlike(r"^-?[0-9]+$"), c.cast("int"))

def entier(col):
    return en_entier(nettoyer(col))

def decimal(c):
    """Idem pour les nombres à virgule (lat, long)."""
    return F.when(c.rlike(r"^-?[0-9]+([.][0-9]+)?$"), c.cast("double"))

def lire_bronze(table):
    df = spark.table(f"workspace.baac.bronze_{table}").where(F.col("_annee") == ANNEE)
    if "Accident_Id" in df.columns:                 # cas du fichier 2022
        df = df.withColumnRenamed("Accident_Id", "Num_Acc")
    return df.withColumnRenamed("Num_Acc", "num_acc")

# ---------- Caractéristiques ----------
car = lire_bronze("caracteristiques")
silver_car = (car.select(
        F.col("num_acc").cast("bigint"),
        F.make_date(entier("an"), entier("mois"),
                    entier("jour")).alias("date_accident"),
        # hrmn vaut "hh:mm" dans les fichiers récents
        en_entier(F.split(nettoyer("hrmn"), ":").getItem(0)).alias("heure"),
        *[entier(c).alias(c) for c in ["lum", "agg", "int", "atm", "col"]],
        nettoyer("dep").alias("dep"),               # texte : 2A, 2B, 971...
        nettoyer("com").alias("com"),
        decimal(F.regexp_replace(nettoyer("lat"), ",", ".")).alias("lat"),
        decimal(F.regexp_replace(nettoyer("long"), ",", ".")).alias("long"),
        F.lit(ANNEE).alias("annee"))
    .dropDuplicates(["num_acc"]))

# ---------- Usagers ----------
usa = lire_bronze("usagers")
silver_usa = usa.select(
        F.col("num_acc").cast("bigint"),
        nettoyer("id_vehicule").alias("id_vehicule"),
        nettoyer("num_veh").alias("num_veh"),
        *[entier(c).alias(c) for c in ["place", "catu", "grav", "sexe", "an_nais", "trajet"]],
        F.lit(ANNEE).alias("annee"))

# ---------- Lieux et véhicules : même principe ----------
lie = lire_bronze("lieux")
silver_lie = (lie.select(F.col("num_acc").cast("bigint"),
        *[entier(c).alias(c) for c in ["catr", "circ", "nbv", "surf", "infra", "situ", "vma"]],
        F.lit(ANNEE).alias("annee"))
    .dropDuplicates(["num_acc"]))

veh = lire_bronze("vehicules")
silver_veh = veh.select(F.col("num_acc").cast("bigint"),
        nettoyer("id_vehicule").alias("id_vehicule"), nettoyer("num_veh").alias("num_veh"),
        *[entier(c).alias(c) for c in ["catv", "obs", "obsm", "choc", "manv", "motor"]],
        F.lit(ANNEE).alias("annee"))

for nom, df in {"caracteristiques": silver_car, "usagers": silver_usa,
                "lieux": silver_lie, "vehicules": silver_veh}.items():
    (df.write.mode("overwrite").option("replaceWhere", f"annee = {ANNEE}")
       .partitionBy("annee").saveAsTable(f"workspace.baac.silver_{nom}"))


# COMMAND ----------

# MAGIC %md
# MAGIC # Etape 6: Controles de qualité et quarantaine

# COMMAND ----------

# Suite du notebook 02_silver
from datetime import datetime
controles = []

def controler(table, regle, df_ko, total):
    nb = df_ko.count()
    controles.append((datetime.now(), ANNEE, table, regle, nb, total, round(100 * nb / max(total, 1), 2)))

car_s = spark.table("workspace.baac.silver_caracteristiques").where(f"annee = {ANNEE}")
usa_s = spark.table("workspace.baac.silver_usagers").where(f"annee = {ANNEE}")
n_car, n_usa = car_s.count(), usa_s.count()

controler("usagers", "grav dans {1,2,3,4}",
          usa_s.where(~F.col("grav").isin(1, 2, 3, 4) | F.col("grav").isNull()), n_usa)
controler("usagers", "accident existant (intégrité)",
          usa_s.join(car_s, "num_acc", "left_anti"), n_usa)
controler("caracteristiques", "date non nulle", car_s.where(F.col("date_accident").isNull()), n_car)
controler("caracteristiques", "coordonnées en France (approx.)",
          car_s.where(~F.col("lat").between(-23, 52) | ~F.col("long").between(-180, 180)), n_car)
controler("caracteristiques", "atm renseigné", car_s.where(F.col("atm").isNull()), n_car)
schema = "date_controle timestamp, annee int, table_ string, regle string, nb_ko long, total long,pct_ko double"
(spark.createDataFrame(controles, schema)
     .write.mode("append").saveAsTable("workspace.baac.qualite_controles"))

# Quarantaine : les usagers dont la gravité est invalide
(usa_s.where(~F.col("grav").isin(1, 2, 3, 4) | F.col("grav").isNull())
      .withColumn("motif", F.lit("grav invalide"))
      .write.mode("append").saveAsTable("workspace.baac.quarantaine_usagers"))
display(spark.table("workspace.baac.qualite_controles").orderBy(F.desc("date_controle")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## contraintes Delta

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ALTER TABLE workspace.baac.silver_usagers
# MAGIC --   ADD CONSTRAINT grav_valide CHECK (grav IS NULL OR grav IN (1, 2, 3, 4));
# MAGIC -- Test : cette insertion doit échouer avec une erreur DELTA_VIOLATE_CONSTRAINT
# MAGIC -- INSERT INTO workspace.baac.silver_usagers (num_acc, grav, annee) VALUES (1, 9, 2023);
