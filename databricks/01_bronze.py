# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("annee", "2023") # paramètre réutilisable pour un job
ANNEE = dbutils.widgets.get("annee")
SOURCE = f"/Volumes/workspace/baac/brut/{ANNEE}/"

def trouver_fichier(prefixe):
    """
    Retourne le chemin du csv qui commence par le prefixe
    """
    for f in dbutils.fs.ls(SOURCE):
        if f.name.lower().startswith(prefixe):
            return f.path
    raise FileNotFoundError(f"Aucun fichier trouvé pour le prefixe {prefixe}* dans {SOURCE}")

TABLES = {"caracteristiques": "caract", "lieux": "lieux", "vehicules": "vehicules", "usagers": "usagers"}

for table, prefixe in TABLES.items():
    df = (spark.read
          .option("header", "true")
          .option("sep", ";")
          .option("encoding", "UTF-8")
          .csv(trouver_fichier(prefixe))
          .withColumn("_fichier_source", F.col("_metadata.file_path"))
          .withColumn("_date_ingestion", F.current_timestamp())
          .withColumn("_annee", F.lit(ANNEE)))
    (df.write
     .mode("overwrite")
     .option("replaceWhere", f"_annee = {ANNEE}")
     .partitionBy("_annee")
     .saveAsTable(f"workspace.baac.bronze_{table}"))
    print(f"{table} : {df.count():>8} lignes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exploration de Delta : historique, time travel, RESTORE

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Format, emplacement, nombre de fichiers, taille
# MAGIC DESCRIBE DETAIL workspace.baac.bronze_usagers;
# MAGIC
# MAGIC -- On simule une erreur de manipulation
# MAGIC DELETE FROM workspace.baac.bronze_usagers WHERE grav = '-1';
# MAGIC
# MAGIC -- Historique : Une ligne par version(WRITE, DELETE...)
# MAGIC DESCRIBE HISTORY workspace.baac.bronze_usagers;
# MAGIC
# MAGIC -- Lire la table telle qu'elle était avant la suppression
# MAGIC SELECT COUNT(*)  FROM workspace.baac.bronze_usagers VERSION AS OF 0;
# MAGIC
# MAGIC -- Revenir en arriere
# MAGIC RESTORE TABLE workspace.baac.bronze_usagers TO VERSION AS OF 0;
