-- silver.caracteristiques : une ligne par accident, typée, validée et enrichie.
WITH src AS (
    SELECT * FROM bronze.caracteristiques WHERE _annee = {{annee}}
),
type AS (
    SELECT
        identifiant(num_acc)                                   AS num_acc,
        entier(jour) AS jour, entier(mois) AS mois,
        CASE WHEN entier(an) < 100 THEN 2000 + entier(an) ELSE entier(an) END AS an,
        -- hrmn vaut '07:40' (fichiers récents) ou '740' (anciens) : on garde les chiffres
        lpad(regexp_replace(nettoyer(hrmn), '[^0-9]', '', 'g'), 4, '0') AS hhmm,
        entier(lum) AS lum, entier(agg) AS agg, entier("int") AS "int",
        entier(atm) AS atm, entier(col) AS col,
        upper(nettoyer(dep)) AS dep,          -- texte : 2A, 2B, 971...
        nettoyer(com) AS com,
        nettoyer(adr) AS adr,
        decimal_fr(lat) AS lat, decimal_fr(long) AS long,
        _annee AS annee
    FROM src
),
enrichi AS (
    SELECT *,
        TRY_CAST(printf('%04d-%02d-%02d', an, mois, jour) AS DATE)  AS date_accident,
        TRY_CAST(substr(hhmm, 1, 2) AS INTEGER)                      AS h,
        TRY_CAST(substr(hhmm, 3, 2) AS INTEGER)                      AS m,
        CASE WHEN dep LIKE '97%'          -- outre-mer : coordonnées présentes et non nulles
             THEN lat IS NOT NULL AND long IS NOT NULL AND NOT (lat = 0 AND long = 0)
             ELSE lat BETWEEN 41.0 AND 51.6 AND long BETWEEN -5.5 AND 9.8   -- métropole + Corse
        END                                                          AS coord_valide
    FROM type
)
SELECT
    num_acc,
    date_accident,
    isodow(date_accident)                          AS jour_semaine,     -- 1 = lundi
    isodow(date_accident) IN (6, 7)                AS est_weekend,
    CASE WHEN h BETWEEN 0 AND 23 THEN h END        AS heure,
    CASE WHEN m BETWEEN 0 AND 59 THEN m END        AS minute,
    tranche_horaire(CASE WHEN h BETWEEN 0 AND 23 THEN h END) AS tranche_horaire,
    lum, agg, "int", atm, col,
    dep, com, adr,
    CASE WHEN coord_valide THEN lat END            AS lat,
    CASE WHEN coord_valide THEN long END           AS long,
    coalesce(coord_valide, false)                  AS coord_valide,
    dep LIKE '97%'                                 AS est_outre_mer,
    annee
FROM enrichi
WHERE num_acc IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY num_acc ORDER BY date_accident) = 1
