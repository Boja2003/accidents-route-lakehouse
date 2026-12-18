"""Référentiels : libellés des codes BAAC (d'après la notice officielle data.gouv.fr).

Chargés dans la table ref.libelles(variable, code, libelle), puis joints dans la couche gold.
Garder les libellés dans une table plutôt que dans des CASE WHEN dispersés permet de les
corriger à un seul endroit.
"""
from __future__ import annotations

import duckdb

LIBELLES: dict[str, dict[int, str]] = {
    "lum": {1: "Plein jour", 2: "Crépuscule ou aube", 3: "Nuit sans éclairage public",
            4: "Nuit avec éclairage non allumé", 5: "Nuit avec éclairage allumé"},
    "agg": {1: "Hors agglomération", 2: "En agglomération"},
    "int": {1: "Hors intersection", 2: "Intersection en X", 3: "Intersection en T",
            4: "Intersection en Y", 5: "Intersection à plus de 4 branches", 6: "Giratoire",
            7: "Place", 8: "Passage à niveau", 9: "Autre intersection"},
    "atm": {1: "Normale", 2: "Pluie légère", 3: "Pluie forte", 4: "Neige - grêle",
            5: "Brouillard - fumée", 6: "Vent fort - tempête", 7: "Temps éblouissant",
            8: "Temps couvert", 9: "Autre"},
    "col": {1: "Deux véhicules - frontale", 2: "Deux véhicules - par l'arrière",
            3: "Deux véhicules - par le côté", 4: "Trois véhicules et plus - en chaîne",
            5: "Trois véhicules et plus - collisions multiples", 6: "Autre collision",
            7: "Sans collision"},
    "catr": {1: "Autoroute", 2: "Route nationale", 3: "Route départementale", 4: "Voie communale",
             5: "Hors réseau public", 6: "Parc de stationnement", 7: "Route de métropole urbaine",
             9: "Autre"},
    "surf": {1: "Normale", 2: "Mouillée", 3: "Flaques", 4: "Inondée", 5: "Enneigée", 6: "Boue",
             7: "Verglacée", 8: "Corps gras - huile", 9: "Autre"},
    "circ": {1: "Sens unique", 2: "Bidirectionnelle", 3: "Chaussées séparées",
             4: "Voies d'affectation variable"},
    "grav": {1: "Indemne", 2: "Tué", 3: "Blessé hospitalisé", 4: "Blessé léger"},
    "catu": {1: "Conducteur", 2: "Passager", 3: "Piéton"},
    "sexe": {1: "Masculin", 2: "Féminin"},
    "trajet": {1: "Domicile - travail", 2: "Domicile - école", 3: "Courses - achats",
               4: "Utilisation professionnelle", 5: "Promenade - loisirs", 9: "Autre"},
    "motor": {1: "Hydrocarbures", 2: "Hybride électrique", 3: "Électrique", 4: "Hydrogène",
              5: "Humaine", 6: "Autre"},
}

# Regroupement des catégories de véhicules (catv) en familles lisibles pour l'analyse.
FAMILLES_CATV: dict[str, list[int]] = {
    "Vélo / VAE": [1, 80],
    "EDP (trottinette...)": [50, 60],
    "Deux-roues motorisé": [2, 30, 31, 32, 33, 34, 41, 42, 43],
    "Voiture": [3, 7],
    "Utilitaire": [10],
    "Poids lourd": [13, 14, 15, 16, 17],
    "Transport en commun": [37, 38, 39, 40],
    "Autre": [0, 20, 21, 35, 36, 99],
}


def charger(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS ref")
    con.execute("CREATE OR REPLACE TABLE ref.libelles (variable VARCHAR, code INTEGER, libelle VARCHAR)")
    lignes = [(v, c, l) for v, codes in LIBELLES.items() for c, l in codes.items()]
    lignes += [("famille_catv", c, f) for f, codes in FAMILLES_CATV.items() for c in codes]
    con.executemany("INSERT INTO ref.libelles VALUES (?, ?, ?)", lignes)
