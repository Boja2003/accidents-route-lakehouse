-- silver.usagers : une ligne par personne impliquée, avec l'âge et des indicateurs de gravité.
WITH src AS (
    SELECT * FROM bronze.usagers WHERE _annee = {{annee}}
),
type AS (
    SELECT
        identifiant(id_usager)     AS id_usager,
        identifiant(id_vehicule)   AS id_vehicule,
        identifiant(num_acc)       AS num_acc,
        nettoyer(num_veh)          AS num_veh,
        entier(place)              AS place,
        entier(catu)               AS catu,
        entier(grav)               AS grav,
        entier(sexe)               AS sexe,
        entier(an_nais)            AS an_nais,
        entier_sans_zero(trajet)   AS trajet,     -- 0 et -1 = non renseigné
        entier(secu1) AS secu1, entier(secu2) AS secu2, entier(secu3) AS secu3,
        entier(locp) AS locp, entier(actp) AS actp, entier(etatp) AS etatp,
        _annee                     AS annee
    FROM src
)
SELECT
    id_usager, id_vehicule, num_acc, num_veh, place, catu, grav, sexe, an_nais,
    CASE WHEN annee - an_nais BETWEEN 0 AND 110 THEN annee - an_nais END AS age,
    CASE WHEN annee - an_nais NOT BETWEEN 0 AND 110 OR an_nais IS NULL THEN NULL
         WHEN annee - an_nais < 18 THEN '0-17'
         WHEN annee - an_nais < 25 THEN '18-24'
         WHEN annee - an_nais < 35 THEN '25-34'
         WHEN annee - an_nais < 45 THEN '35-44'
         WHEN annee - an_nais < 55 THEN '45-54'
         WHEN annee - an_nais < 65 THEN '55-64'
         WHEN annee - an_nais < 75 THEN '65-74'
         ELSE '75+' END                                               AS classe_age,
    trajet, secu1, secu2, secu3, locp, actp, etatp,
    grav = 2 AS est_tue,
    grav = 3 AS est_blesse_hospitalise,
    grav = 4 AS est_blesse_leger,
    grav = 1 AS est_indemne,
    annee
FROM type
WHERE id_usager IS NOT NULL
  AND num_acc IN (SELECT num_acc FROM silver.caracteristiques WHERE annee = {{annee}})
QUALIFY row_number() OVER (PARTITION BY id_usager ORDER BY num_veh) = 1
