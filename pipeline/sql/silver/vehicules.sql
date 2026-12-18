-- silver.vehicules : une ligne par véhicule impliqué.
-- 0 = « inconnu » pour senc, manv et motor (-> NULL) ; mais 0 = « aucun » pour obs, obsm
-- et choc (on le garde : « pas d'obstacle » est une information).
WITH src AS (
    SELECT * FROM bronze.vehicules WHERE _annee = {{annee}}
)
SELECT
    identifiant(id_vehicule)     AS id_vehicule,
    identifiant(num_acc)         AS num_acc,
    nettoyer(num_veh)            AS num_veh,
    entier_sans_zero(senc)       AS senc,
    entier(catv)                 AS catv,
    entier(obs)                  AS obs,
    entier(obsm)                 AS obsm,
    entier(choc)                 AS choc,
    entier_sans_zero(manv)       AS manv,
    entier_sans_zero(motor)      AS motor,
    entier(occutc)               AS occutc,   -- vide = non concerné (pas un transport en commun)
    _annee                       AS annee
FROM src
WHERE identifiant(id_vehicule) IS NOT NULL
  AND identifiant(num_acc) IN (SELECT num_acc FROM silver.caracteristiques WHERE annee = {{annee}})
QUALIFY row_number() OVER (PARTITION BY identifiant(id_vehicule) ORDER BY num_veh) = 1
