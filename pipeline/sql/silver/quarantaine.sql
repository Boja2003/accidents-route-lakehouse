-- silver.quarantaine : lignes brutes écartées de silver, avec le motif.
-- On ne supprime jamais une ligne sans trace : on peut l'analyser, la corriger à la source
-- et la rejouer.
WITH acc AS (SELECT num_acc FROM silver.caracteristiques WHERE annee = {{annee}})
SELECT 'caracteristiques' AS table_source, nettoyer(num_acc) AS cle,
       'num_acc absent ou illisible' AS motif, to_json(b) AS ligne_brute, _annee AS annee
FROM bronze.caracteristiques b
WHERE _annee = {{annee}} AND identifiant(num_acc) IS NULL
UNION ALL
SELECT 'lieux', nettoyer(num_acc), 'accident absent ou inconnu dans caracteristiques', to_json(b), _annee
FROM bronze.lieux b
WHERE _annee = {{annee}}
  AND (identifiant(num_acc) IS NULL OR identifiant(num_acc) NOT IN (SELECT num_acc FROM acc))
UNION ALL
SELECT 'vehicules', nettoyer(id_vehicule),
       CASE WHEN identifiant(id_vehicule) IS NULL THEN 'id_vehicule absent ou illisible'
            ELSE 'accident absent ou inconnu dans caracteristiques' END, to_json(b), _annee
FROM bronze.vehicules b
WHERE _annee = {{annee}}
  AND (identifiant(id_vehicule) IS NULL OR identifiant(num_acc) IS NULL
       OR identifiant(num_acc) NOT IN (SELECT num_acc FROM acc))
UNION ALL
SELECT 'usagers', nettoyer(id_usager),
       CASE WHEN identifiant(id_usager) IS NULL THEN 'id_usager absent ou illisible'
            ELSE 'accident absent ou inconnu dans caracteristiques' END, to_json(b), _annee
FROM bronze.usagers b
WHERE _annee = {{annee}}
  AND (identifiant(id_usager) IS NULL OR identifiant(num_acc) IS NULL
       OR identifiant(num_acc) NOT IN (SELECT num_acc FROM acc))
