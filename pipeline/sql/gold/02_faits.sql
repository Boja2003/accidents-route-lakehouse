-- ---------- fact_accidents : grain = un accident ----------
CREATE OR REPLACE TABLE gold.fact_accidents AS
WITH usa AS (
    SELECT num_acc, annee,
           count(*)                                         AS nb_usagers,
           count(*) FILTER (WHERE est_tue)                  AS nb_tues,
           count(*) FILTER (WHERE est_blesse_hospitalise)   AS nb_blesses_hospitalises,
           count(*) FILTER (WHERE est_blesse_leger)         AS nb_blesses_legers,
           count(*) FILTER (WHERE est_indemne)              AS nb_indemnes,
           count(*) FILTER (WHERE catu = 3)                 AS nb_pietons
    FROM silver.usagers GROUP BY num_acc, annee
),
veh AS (
    SELECT num_acc, annee, count(*) AS nb_vehicules FROM silver.vehicules GROUP BY num_acc, annee
)
SELECT
    c.num_acc,
    c.annee,
    CAST(strftime(c.date_accident, '%Y%m%d') AS INTEGER)   AS date_key,
    coalesce(c.heure, -1)                                    AS heure,
    g.geo_key,
    d.cond_key,
    r.route_key,
    c.lat, c.long, c.coord_valide,
    coalesce(v.nb_vehicules, 0)              AS nb_vehicules,
    coalesce(u.nb_usagers, 0)                AS nb_usagers,
    coalesce(u.nb_tues, 0)                   AS nb_tues,
    coalesce(u.nb_blesses_hospitalises, 0)   AS nb_blesses_hospitalises,
    coalesce(u.nb_blesses_legers, 0)         AS nb_blesses_legers,
    coalesce(u.nb_indemnes, 0)               AS nb_indemnes,
    coalesce(u.nb_pietons, 0)                AS nb_pietons,
    -- indice pondéré : un tué pèse 100, un blessé hospitalisé 10, un blessé léger 1
    100 * coalesce(u.nb_tues, 0) + 10 * coalesce(u.nb_blesses_hospitalises, 0)
        + coalesce(u.nb_blesses_legers, 0)   AS indice_gravite,
    CASE WHEN u.nb_tues > 0 THEN 'Mortel'
         WHEN u.nb_blesses_hospitalises > 0 THEN 'Grave'
         WHEN u.nb_blesses_legers > 0 THEN 'Léger'
         ELSE 'Sans blessé déclaré' END      AS gravite_accident
FROM silver.caracteristiques c
LEFT JOIN silver.lieux l USING (num_acc, annee)
LEFT JOIN usa u USING (num_acc, annee)
LEFT JOIN veh v USING (num_acc, annee)
LEFT JOIN gold.dim_geographie g
       ON g.dep = coalesce(c.dep, '?') AND g.com = coalesce(c.com, '?')
LEFT JOIN gold.dim_conditions d
       ON d.lum IS NOT DISTINCT FROM c.lum AND d.atm IS NOT DISTINCT FROM c.atm
      AND d.agg IS NOT DISTINCT FROM c.agg AND d."int" IS NOT DISTINCT FROM c."int"
      AND d.col IS NOT DISTINCT FROM c.col AND d.surf IS NOT DISTINCT FROM l.surf
LEFT JOIN gold.dim_route r
       ON r.catr IS NOT DISTINCT FROM l.catr AND r.circ IS NOT DISTINCT FROM l.circ
      AND r.vma IS NOT DISTINCT FROM l.vma;

-- ---------- fact_usagers : grain = une personne impliquée ----------
-- Corrige un défaut de granularité : un accident a plusieurs véhicules, donc dim_vehicule ne
-- peut pas être reliée directement à fact_accidents. Elle est reliée à ce fait-ci.
CREATE OR REPLACE TABLE gold.fact_usagers AS
SELECT
    u.id_usager,
    u.num_acc,
    u.id_vehicule,
    u.annee,
    f.date_key,
    f.heure,
    f.geo_key,
    u.catu, libelle('catu', u.catu)     AS categorie_usager,
    u.grav, libelle('grav', u.grav)     AS gravite,
    u.sexe, libelle('sexe', u.sexe)     AS sexe_libelle,
    u.age, coalesce(u.classe_age, 'Non renseigné') AS classe_age,
    u.trajet, libelle('trajet', u.trajet) AS motif_trajet,
    CAST(u.est_tue AS INTEGER)                AS tue,
    CAST(u.est_blesse_hospitalise AS INTEGER) AS blesse_hospitalise,
    CAST(u.est_blesse_leger AS INTEGER)       AS blesse_leger
FROM silver.usagers u
JOIN gold.fact_accidents f USING (num_acc, annee);
