# Databricks notebook source
# Notebook 03_gold
from pyspark.sql import functions as F
dbutils.widgets.text("annee", "2023")
ANNEE = int(dbutils.widgets.get("annee"))
s = lambda t: spark.table(f"workspace.baac.silver_{t}").where(F.col("annee") == ANNEE)
fait = (s("usagers").alias("u")
    .join(s("caracteristiques").alias("c"), "num_acc")
    .join(s("lieux").alias("l"), "num_acc", "left")
    .join(s("vehicules").select("num_acc", "id_vehicule", "catv").alias("v"),
          ["num_acc", "id_vehicule"], "left")
    .select("num_acc", "c.date_accident", "c.heure", "c.dep", "c.agg", "c.lum", "c.atm",
            "l.catr", "l.vma", "v.catv", "u.catu", "u.grav", "u.sexe",
            (F.year("c.date_accident") - F.col("u.an_nais")).alias("age"),
            F.lit(ANNEE).alias("annee")))
(fait.write.mode("overwrite").option("replaceWhere", f"annee = {ANNEE}")
     .partitionBy("annee").saveAsTable("workspace.baac.gold_fait_usager"))
# Dimension date générée (indépendante des données)
spark.sql(f"""
  CREATE OR REPLACE TABLE workspace.baac.gold_dim_date AS
  SELECT d AS date, year(d) AS annee, month(d) AS mois, date_format(d, 'MMMM') AS nom_mois,
         dayofweek(d) AS jour_semaine, dayofweek(d) IN (1, 7) AS est_weekend
  FROM (SELECT explode(sequence(DATE'{ANNEE}-01-01', DATE'{ANNEE}-12-31', INTERVAL 1 DAY)) AS d)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Indicateurs par département et par mois
# MAGIC CREATE OR REPLACE TABLE workspace.baac.gold_kpi_dep_mois AS
# MAGIC SELECT dep, month(date_accident) AS mois,
# MAGIC        COUNT(DISTINCT num_acc)                      AS nb_accidents,
# MAGIC        COUNT(*)                                     AS nb_usagers,
# MAGIC        SUM(CASE WHEN grav = 2 THEN 1 ELSE 0 END)    AS nb_tues,
# MAGIC        SUM(CASE WHEN grav = 3 THEN 1 ELSE 0 END)    AS nb_hospitalises,
# MAGIC        ROUND(100 * SUM(CASE WHEN grav = 2 THEN 1 ELSE 0 END) / COUNT(*), 2) AS taux_mortalite_pct
# MAGIC FROM workspace.baac.gold_fait_usager
# MAGIC GROUP BY dep, month(date_accident);
# MAGIC SELECT dep, SUM(nb_tues) AS tues FROM workspace.baac.gold_kpi_dep_mois
# MAGIC GROUP BY dep ORDER BY tues DESC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC # Etape 8 : Mises à jour incrémentales avec MERGE

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW corrections AS
# MAGIC SELECT num_acc, date_accident, heure, lum, agg, int, 1 AS atm, col, dep, com, lat, long, annee
# MAGIC FROM workspace.baac.silver_caracteristiques WHERE atm IS NULL LIMIT 50;   -- météo corrigée
# MAGIC MERGE INTO workspace.baac.silver_caracteristiques AS cible
# MAGIC USING corrections AS src
# MAGIC ON cible.num_acc = src.num_acc
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC DESCRIBE HISTORY workspace.baac.silver_caracteristiques;  -- regarde operationMetrics

# COMMAND ----------

# MAGIC %md
# MAGIC Cas 2 : dimension historisée (SCD de type 2)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.baac.dim_departement (
# MAGIC   dep STRING, nom STRING, region STRING,
# MAGIC   date_debut DATE, date_fin DATE, est_courant BOOLEAN);
# MAGIC INSERT INTO workspace.baac.dim_departement VALUES
# MAGIC   ('34', 'Hérault', 'Languedoc-Roussillon', DATE'2010-01-01', NULL, true),
# MAGIC   ('75', 'Paris',   'Île-de-France',        DATE'2010-01-01', NULL, true);
# MAGIC -- Nouvelle version du référentiel : l'Hérault change de région, l'Aude apparaît
# MAGIC CREATE OR REPLACE TEMP VIEW src_dep AS
# MAGIC SELECT * FROM VALUES ('34', 'Hérault', 'Occitanie'), ('75', 'Paris', 'Île-de-France'),
# MAGIC                      ('11', 'Aude', 'Occitanie') AS t(dep, nom, region);
# MAGIC MERGE INTO workspace.baac.dim_departement AS t
# MAGIC USING (
# MAGIC   SELECT s.dep AS cle, s.* FROM src_dep s                          -- pour fermer ou insérer
# MAGIC   UNION ALL
# MAGIC   SELECT NULL AS cle, s.* FROM src_dep s                           -- nouvelle version des lignes modifiées
# MAGIC   JOIN workspace.baac.dim_departement d
# MAGIC     ON s.dep = d.dep AND d.est_courant AND s.region <> d.region
# MAGIC ) AS m
# MAGIC ON t.dep = m.cle AND t.est_courant
# MAGIC WHEN MATCHED AND t.region <> m.region THEN
# MAGIC   UPDATE SET est_courant = false, date_fin = current_date()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (dep, nom, region, date_debut, date_fin, est_courant)
# MAGIC   VALUES (m.dep, m.nom, m.region, current_date(), NULL, true);
# MAGIC SELECT * FROM workspace.baac.dim_departement ORDER BY dep, date_debut;

# COMMAND ----------

# MAGIC %md
# MAGIC # Etape 9 : optimisation et maintenance

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE workspace.baac.gold_fait_usager ZORDER BY (dep);   -- regroupe les fichiers et trie par dep
# MAGIC DESCRIBE DETAIL workspace.baac.gold_fait_usager;           -- numFiles a diminué
# MAGIC -- Alternative moderne : le liquid clustering, défini sur la table
# MAGIC -- ALTER TABLE workspace.baac.gold_kpi_dep_mois CLUSTER BY (dep);
# MAGIC VACUUM workspace.baac.bronze_usagers;                      
