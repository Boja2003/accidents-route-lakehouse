-- Couche gold : modèle en étoile reconstruit entièrement à partir de silver à chaque exécution.
-- Le volume est faible (~55 000 accidents par an) : une reconstruction complète est simple et
-- garantit la cohérence. À plus gros volume, on passerait à un chargement incrémental (MERGE).

CREATE SCHEMA IF NOT EXISTS gold;

CREATE OR REPLACE MACRO libelle(v, c) AS
    coalesce((SELECT l.libelle FROM ref.libelles l WHERE l.variable = v AND l.code = c), 'Non renseigné');

-- ---------- dim_date : un jour par ligne, pour chaque année présente en silver ----------
CREATE OR REPLACE TABLE gold.dim_date AS
WITH annees AS (SELECT DISTINCT annee FROM silver.caracteristiques),
jours AS (
    SELECT CAST(d AS DATE) AS date
    FROM annees, range(make_date(annee, 1, 1), make_date(annee + 1, 1, 1), INTERVAL 1 DAY) t(d)
)
SELECT
    CAST(strftime(date, '%Y%m%d') AS INTEGER)    AS date_key,
    date,
    day(date) AS jour, month(date) AS mois, year(date) AS annee, quarter(date) AS trimestre,
    ['janvier','février','mars','avril','mai','juin','juillet','août','septembre',
     'octobre','novembre','décembre'][month(date)]                   AS mois_libelle,
    isodow(date)                                                      AS jour_semaine,
    ['lundi','mardi','mercredi','jeudi','vendredi','samedi','dimanche'][isodow(date)] AS jour_libelle,
    isodow(date) IN (6, 7)                                            AS est_weekend
FROM jours;

-- ---------- dim_heure ----------
CREATE OR REPLACE TABLE gold.dim_heure AS
SELECT h AS heure, tranche_horaire(h) AS tranche_horaire
FROM range(0, 24) t(h)
UNION ALL SELECT -1, 'Non renseigné';

-- ---------- dim_geographie : département / commune ----------
CREATE OR REPLACE TABLE gold.dim_geographie AS
SELECT
    row_number() OVER (ORDER BY dep, com) AS geo_key,
    dep, com, est_outre_mer
FROM (SELECT DISTINCT coalesce(dep, '?') AS dep, coalesce(com, '?') AS com,
                      coalesce(est_outre_mer, false) AS est_outre_mer
      FROM silver.caracteristiques);

-- ---------- dim_conditions : dimension « fourre-tout » (junk dimension) ----------
-- Regroupe les petits attributs de contexte : on stocke chaque combinaison une seule fois.
CREATE OR REPLACE TABLE gold.dim_conditions AS
WITH combos AS (
    SELECT DISTINCT c.lum, c.atm, c.agg, c."int", c.col, l.surf
    FROM silver.caracteristiques c
    LEFT JOIN silver.lieux l USING (num_acc, annee)
)
SELECT
    row_number() OVER (ORDER BY lum, atm, agg, "int", col, surf) AS cond_key,
    lum, libelle('lum', lum)   AS eclairage,
    atm, libelle('atm', atm)   AS meteo,
    agg, libelle('agg', agg)   AS agglomeration,
    "int", libelle('int', "int") AS intersection,
    col, libelle('col', col)   AS type_collision,
    surf, libelle('surf', surf) AS etat_surface
FROM combos;

-- ---------- dim_route ----------
CREATE OR REPLACE TABLE gold.dim_route AS
WITH combos AS (SELECT DISTINCT catr, circ, vma FROM silver.lieux)
SELECT
    row_number() OVER (ORDER BY catr, circ, vma) AS route_key,
    catr, libelle('catr', catr) AS categorie_route,
    circ, libelle('circ', circ) AS regime_circulation,
    vma,
    CASE WHEN vma IS NULL THEN 'Non renseignée'
         WHEN vma <= 30 THEN '≤ 30 km/h'
         WHEN vma <= 50 THEN '31-50 km/h'
         WHEN vma <= 80 THEN '51-80 km/h'
         WHEN vma <= 110 THEN '81-110 km/h'
         ELSE '> 110 km/h' END AS classe_vitesse
FROM combos;

-- ---------- dim_vehicule ----------
CREATE OR REPLACE TABLE gold.dim_vehicule AS
SELECT
    id_vehicule, num_acc, num_veh, catv,
    libelle('famille_catv', catv) AS famille_vehicule,
    motor, libelle('motor', motor) AS motorisation,
    obs, obsm, choc, manv, annee
FROM silver.vehicules;
