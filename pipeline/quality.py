"""Contrôles qualité : mesurés à chaque exécution et historisés dans audit.controles_qualite.

Chaque contrôle renvoie (nb_lignes_en_erreur, nb_lignes_controlees).
  * BLOQUANT : au-delà du seuil, le pipeline s'arrête AVANT de publier la couche suivante ;
  * ALERTE   : on publie quand même, mais l'anomalie est tracée et visible dans le rapport.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

import duckdb

log = logging.getLogger(__name__)


class QualiteBloquante(Exception):
    """Levée quand au moins un contrôle BLOQUANT dépasse son seuil."""


@dataclass(frozen=True)
class Controle:
    code: str
    couche: str          # 'silver' ou 'gold'
    description: str
    sql: str             # doit renvoyer une ligne : (nb_ko, total)
    gravite: str         # 'BLOQUANT' ou 'ALERTE'
    seuil_pct: float = 0.0   # pourcentage d'erreurs toléré


A = "annee = {a}"   # filtre sur l'année traitée

CONTROLES: list[Controle] = [
    # ---------------------------------------------------------------- silver
    # Contrôles de volumétrie : chaque ligne bronze doit se retrouver en silver OU en quarantaine.
    # (Ajoutés après un vrai bug : une clé mal convertie vidait silver.usagers sans rien bloquer.)
    *[Controle(f"S01{lettre}", "silver",
               f"Aucune ligne perdue entre bronze et silver (hors quarantaine) - {t}",
               f"""SELECT (SELECT count(*) FROM bronze.{t} WHERE _annee = {{a}})
                        - (SELECT count(*) FROM silver.{t} WHERE {A})
                        - (SELECT count(*) FROM silver.quarantaine WHERE {A} AND table_source = '{t}'),
                          (SELECT count(*) FROM bronze.{t} WHERE _annee = {{a}})""",
               "BLOQUANT")
      for lettre, t in zip("abc", ["caracteristiques", "vehicules", "usagers"])],
    Controle("S01d", "silver", "Tables silver non vides",
             f"""SELECT (SELECT count(*) = 0 FROM silver.caracteristiques WHERE {A})::INT
                      + (SELECT count(*) = 0 FROM silver.lieux WHERE {A})::INT
                      + (SELECT count(*) = 0 FROM silver.vehicules WHERE {A})::INT
                      + (SELECT count(*) = 0 FROM silver.usagers WHERE {A})::INT, 4""",
             "BLOQUANT"),
    Controle("S02", "silver", "Clé num_acc unique dans caracteristiques",
             f"SELECT count(*) - count(DISTINCT num_acc), count(*) FROM silver.caracteristiques WHERE {A}",
             "BLOQUANT"),
    Controle("S03", "silver", "Clé id_vehicule unique dans vehicules",
             f"SELECT count(*) - count(DISTINCT id_vehicule), count(*) FROM silver.vehicules WHERE {A}",
             "BLOQUANT"),
    Controle("S04", "silver", "Clé id_usager unique dans usagers",
             f"SELECT count(*) - count(DISTINCT id_usager), count(*) FROM silver.usagers WHERE {A}",
             "BLOQUANT"),
    Controle("S05", "silver", "Une seule ligne lieux par accident après dédoublonnage",
             f"SELECT count(*) - count(DISTINCT num_acc), count(*) FROM silver.lieux WHERE {A}",
             "BLOQUANT"),
    Controle("S06", "silver", "Gravité (grav) renseignée pour chaque usager",
             f"SELECT count(*) FILTER (WHERE grav NOT IN (1,2,3,4) OR grav IS NULL), count(*) "
             f"FROM silver.usagers WHERE {A}",
             "BLOQUANT"),
    Controle("S07", "silver", "Date d'accident valide",
             f"SELECT count(*) FILTER (WHERE date_accident IS NULL), count(*) FROM silver.caracteristiques WHERE {A}",
             "BLOQUANT"),
    Controle("S08", "silver", "Usager rattaché à un véhicule connu",
             f"""SELECT count(*) FILTER (WHERE u.id_vehicule IS NOT NULL AND v.id_vehicule IS NULL), count(*)
                 FROM silver.usagers u LEFT JOIN silver.vehicules v USING (id_vehicule)
                 WHERE u.{A}""",
             "ALERTE", 0.5),
    Controle("S09", "silver", "Accident avec au moins une ligne lieux",
             f"""SELECT count(*) FILTER (WHERE l.num_acc IS NULL), count(*)
                 FROM silver.caracteristiques c LEFT JOIN silver.lieux l USING (num_acc, annee)
                 WHERE c.{A}""",
             "ALERTE", 1.0),
    Controle("S10", "silver", "Coordonnées GPS valides (dans les bornes France)",
             f"SELECT count(*) FILTER (WHERE NOT coord_valide), count(*) FROM silver.caracteristiques WHERE {A}",
             "ALERTE", 5.0),
    Controle("S11", "silver", "nbv convertible en entier (ex. '#VALEURMULTI')",
             # mesuré sur bronze : le dédoublonnage de lieux masquerait une partie des cas
             f"SELECT count(*) FILTER (WHERE non_convertible(nbv)), count(*) FROM bronze.lieux WHERE _{A}",
             "ALERTE", 1.0),
    Controle("S12", "silver", "Vitesse maximale autorisée plausible (5-130 km/h)",
             f"SELECT count(*) FILTER (WHERE vma_aberrante), count(*) FROM silver.lieux WHERE {A}",
             "ALERTE", 2.0),
    Controle("S13", "silver", "Âge calculable (année de naissance présente et plausible)",
             f"SELECT count(*) FILTER (WHERE age IS NULL), count(*) FROM silver.usagers WHERE {A}",
             "ALERTE", 5.0),
    Controle("S14", "silver", "Volume mis en quarantaine (toutes tables)",
             f"""SELECT (SELECT count(*) FROM silver.quarantaine WHERE {A}),
                        (SELECT count(*) FROM bronze.usagers WHERE _annee = {{a}})
                      + (SELECT count(*) FROM bronze.vehicules WHERE _annee = {{a}})
                      + (SELECT count(*) FROM bronze.caracteristiques WHERE _annee = {{a}})""",
             "BLOQUANT", 1.0),
    # ---------------------------------------------------------------- gold
    Controle("G01", "gold", "Réconciliation : autant d'accidents en gold qu'en silver",
             f"""SELECT abs((SELECT count(*) FROM gold.fact_accidents WHERE {A})
                          - (SELECT count(*) FROM silver.caracteristiques WHERE {A})),
                        (SELECT count(*) FROM silver.caracteristiques WHERE {A})""",
             "BLOQUANT"),
    Controle("G02", "gold", "Réconciliation : somme nb_usagers = nombre d'usagers silver",
             f"""SELECT abs((SELECT sum(nb_usagers) FROM gold.fact_accidents WHERE {A})
                          - (SELECT count(*) FROM silver.usagers WHERE {A})),
                        (SELECT count(*) FROM silver.usagers WHERE {A})""",
             "BLOQUANT"),
    Controle("G03", "gold", "Clés étrangères de fact_accidents toutes résolues",
             f"""SELECT count(*) FILTER (WHERE d.date_key IS NULL OR f.geo_key IS NULL
                                         OR f.cond_key IS NULL OR f.route_key IS NULL), count(*)
                 FROM gold.fact_accidents f LEFT JOIN gold.dim_date d USING (date_key)
                 WHERE f.{A}""",
             "BLOQUANT"),
    Controle("G04", "gold", "Accident corporel avec au moins une victime (définition BAAC)",
             f"""SELECT count(*) FILTER (WHERE nb_tues + nb_blesses_hospitalises + nb_blesses_legers = 0),
                        count(*) FROM gold.fact_accidents WHERE {A}""",
             "ALERTE", 1.0),
]


def init(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS audit")
    con.execute("""CREATE TABLE IF NOT EXISTS audit.controles_qualite (
        run_id VARCHAR, annee INTEGER, code VARCHAR, couche VARCHAR, description VARCHAR,
        gravite VARCHAR, nb_ko BIGINT, total BIGINT, pct_ko DOUBLE, seuil_pct DOUBLE,
        statut VARCHAR, controle_le TIMESTAMP DEFAULT now())""")


def executer(con: duckdb.DuckDBPyConnection, couche: str, annee: int, run_id: str) -> list[dict]:
    init(con)
    resultats = []
    for c in (c for c in CONTROLES if c.couche == couche):
        nb_ko, total = con.execute(c.sql.format(a=int(annee))).fetchone()
        nb_ko, total = int(nb_ko or 0), int(total or 0)
        pct = round(100 * nb_ko / total, 3) if total else 0.0
        ok = pct <= c.seuil_pct if c.seuil_pct else nb_ko == 0
        statut = "OK" if ok else ("ÉCHEC" if c.gravite == "BLOQUANT" else "ALERTE")
        resultats.append(dict(code=c.code, description=c.description, gravite=c.gravite,
                              nb_ko=nb_ko, total=total, pct_ko=pct, seuil_pct=c.seuil_pct, statut=statut))
        con.execute("INSERT INTO audit.controles_qualite VALUES (?,?,?,?,?,?,?,?,?,?,?, now())",
                    [run_id, annee, c.code, couche, c.description, c.gravite, nb_ko, total, pct,
                     c.seuil_pct, statut])
        niveau = logging.INFO if statut == "OK" else logging.WARNING
        log.log(niveau, "[qualité] %s %-6s %-70s %6s / %-7s (%.2f %%)",
                c.code, statut, c.description[:70], f"{nb_ko:,}", f"{total:,}", pct)

    echecs = [r for r in resultats if r["statut"] == "ÉCHEC"]
    if echecs:
        raise QualiteBloquante(
            f"{len(echecs)} contrôle(s) bloquant(s) en échec sur la couche {couche} : "
            + ", ".join(f"{r['code']} ({r['nb_ko']} lignes)" for r in echecs))
    return resultats
