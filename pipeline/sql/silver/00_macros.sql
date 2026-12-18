-- Fonctions de nettoyage réutilisées par toutes les tables silver.
-- Principe : une valeur qu'on ne sait pas interpréter devient NULL, elle ne fait JAMAIS
-- échouer le traitement (TRY_CAST). Les contrôles qualité comptent ensuite ces cas.

-- Espaces supprimés ; '', '-1' (« non renseigné » BAAC) et 'N/A' deviennent NULL
CREATE OR REPLACE MACRO nettoyer(x) AS
    CASE WHEN trim(x) IN ('', '-1', 'N/A') THEN NULL ELSE trim(x) END;

-- Entier tolérant : '#VALEURMULTI' -> NULL au lieu d'une erreur CAST_INVALID_INPUT
CREATE OR REPLACE MACRO entier(x) AS TRY_CAST(nettoyer(x) AS INTEGER);

-- Code où 0 signifie aussi « inconnu » (senc, manv, motor, trajet)
CREATE OR REPLACE MACRO entier_sans_zero(x) AS NULLIF(entier(x), 0);

-- Décimal écrit à la française : '47,5627' -> 47.5627
CREATE OR REPLACE MACRO decimal_fr(x) AS TRY_CAST(replace(nettoyer(x), ',', '.') AS DOUBLE);

-- Identifiant avec séparateurs de milliers : '203 988 581' -> 203988581
-- Attention : le séparateur des fichiers 2024 est une ESPACE INSÉCABLE (U+00A0), pas une espace
-- normale. Un simple replace(x, ' ', '') laissait toutes les clés illisibles.
CREATE OR REPLACE MACRO identifiant(x) AS
    TRY_CAST(regexp_replace(nettoyer(x), '[[:space:]\x{00A0}\x{202F}]', '', 'g') AS BIGINT);

-- Vrai si la valeur est renseignée mais impossible à convertir (pour les contrôles qualité)
CREATE OR REPLACE MACRO non_convertible(x) AS (nettoyer(x) IS NOT NULL AND entier(x) IS NULL);

-- Tranche horaire utilisée pour l'analyse
CREATE OR REPLACE MACRO tranche_horaire(h) AS
    CASE WHEN h BETWEEN 0 AND 5 THEN 'Nuit (0h-6h)'
         WHEN h BETWEEN 6 AND 11 THEN 'Matin (6h-12h)'
         WHEN h BETWEEN 12 AND 17 THEN 'Après-midi (12h-18h)'
         WHEN h BETWEEN 18 AND 23 THEN 'Soir (18h-24h)' END;
