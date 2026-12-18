-- silver.lieux : UNE ligne par accident.
-- Le fichier brut contient plusieurs lignes pour un même accident (une par voie concernée,
-- par exemple à une intersection : 70 248 lignes pour 54 402 accidents en 2024).
-- Règle de dédoublonnage : on garde la voie la plus importante (catr le plus petit :
-- autoroute < nationale < départementale...), puis la vitesse maximale la plus élevée.
-- Le nombre de voies déclarées est conservé dans nb_lieux_declares.
WITH src AS (
    SELECT * FROM bronze.lieux WHERE _annee = {{annee}}
),
type AS (
    SELECT
        identifiant(num_acc)     AS num_acc,
        entier(catr)             AS catr,
        nettoyer(voie)           AS voie,
        entier(circ)             AS circ,
        entier(nbv)              AS nbv,          -- '#VALEURMULTI' -> NULL
        non_convertible(nbv)     AS nbv_non_convertible,
        entier(vosp)             AS vosp,
        entier(prof)             AS prof,
        entier(plan)             AS plan,
        decimal_fr(larrout)      AS larrout,
        entier(surf)             AS surf,
        entier(infra)            AS infra,
        entier(situ)             AS situ,
        entier(vma)              AS vma_brute,
        _annee                   AS annee
    FROM src
)
SELECT
    num_acc, catr, voie, circ, nbv, nbv_non_convertible, vosp, prof, plan, larrout,
    surf, infra, situ,
    -- vitesse plausible entre 5 et 130 km/h ; 900, 0 ou -1 deviennent NULL
    CASE WHEN vma_brute BETWEEN 5 AND 130 THEN vma_brute END   AS vma,
    vma_brute IS NOT NULL AND vma_brute NOT BETWEEN 5 AND 130  AS vma_aberrante,
    count(*) OVER (PARTITION BY num_acc)                       AS nb_lieux_declares,
    annee
FROM type
WHERE num_acc IN (SELECT num_acc FROM silver.caracteristiques WHERE annee = {{annee}})
QUALIFY row_number() OVER (
    PARTITION BY num_acc ORDER BY catr NULLS LAST, vma_brute DESC NULLS LAST, voie) = 1
