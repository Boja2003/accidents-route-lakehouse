"""LOAD (couche bronze) : charger les CSV bruts dans l'entrepôt DuckDB, SANS les transformer.

C'est le « L » de ELT : on charge d'abord, on transforme ensuite dans l'entrepôt (en SQL).
  * toutes les colonnes restent en texte (VARCHAR) : aucune valeur ne peut faire échouer
    le chargement, même '#VALEURMULTI' ;
  * seuls les NOMS de colonnes sont harmonisés (minuscules, Accident_Id -> num_acc en 2022) ;
  * colonnes techniques ajoutées : _annee, _fichier_source, _sha256, _charge_le, _run_id ;
  * idempotent : on supprime la partition de l'année avant de la réinsérer ;
  * évolution de schéma : une colonne apparue une nouvelle année est ajoutée à la table.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

import duckdb

from .config import COLONNES_ATTENDUES, COLONNES_OBLIGATOIRES, Config

log = logging.getLogger(__name__)

RENOMMAGES = {"accident_id": "num_acc"}


def detecter_encodage(path: Path) -> str:
    """Les fichiers récents sont en UTF-8, les plus anciens en Latin-1."""
    with path.open("rb") as f:
        echantillon = f.read(1 << 20)
    try:
        echantillon.decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError as e:
        # caractère multi-octets coupé par la limite de lecture : ce n'est pas une vraie erreur
        if len(echantillon) == 1 << 20 and e.start > len(echantillon) - 4:
            return "utf-8"
        return "latin-1"


def charger_fichier(con: duckdb.DuckDBPyConnection, entite: str, path: Path,
                    annee: int, sha: str, run_id: str) -> int:
    encodage = detecter_encodage(path)
    chemin = path.as_posix().replace("'", "''")   # une vue n'accepte pas de paramètre « ? »
    con.execute(
        f"""CREATE OR REPLACE TEMP VIEW _brut AS
            SELECT * FROM read_csv('{chemin}', delim=';', header=true, quote='"',
                                   all_varchar=true, encoding='{encodage}')""")
    colonnes_src = [r[0] for r in con.execute("DESCRIBE _brut").fetchall()]
    colonnes = [RENOMMAGES.get(c.strip().lower(), c.strip().lower()) for c in colonnes_src]
    absentes = [c for c in COLONNES_OBLIGATOIRES[entite] if c not in colonnes]
    if absentes:
        raise ValueError(f"{path.name} : colonnes obligatoires absentes {absentes}")
    select = ", ".join(f'"{s}" AS "{c}"' for s, c in zip(colonnes_src, colonnes))
    table = f"bronze.{entite}"

    existe = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema='bronze' AND table_name=?",
        [entite]).fetchone()[0]
    if not existe:
        con.execute(f"""CREATE TABLE {table} AS
            SELECT {select}, 0::INTEGER AS _annee, ''::VARCHAR AS _fichier_source,
                   ''::VARCHAR AS _sha256, now()::TIMESTAMP AS _charge_le, ''::VARCHAR AS _run_id
            FROM _brut LIMIT 0""")
    else:
        actuelles = {r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()}
        for c in colonnes:
            if c not in actuelles:
                log.warning("[load] %s : nouvelle colonne '%s' ajoutée (évolution de schéma)", table, c)
                con.execute(f'ALTER TABLE {table} ADD COLUMN "{c}" VARCHAR')

    # contrat de schéma : la couche silver doit toujours trouver ses colonnes
    actuelles = {r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()}
    for c in COLONNES_ATTENDUES[entite]:
        if c not in actuelles:
            log.warning("[load] %s : colonne attendue '%s' absente, ajoutée vide", table, c)
            con.execute(f'ALTER TABLE {table} ADD COLUMN "{c}" VARCHAR')
    manquantes = [c for c in COLONNES_ATTENDUES[entite] if c not in colonnes]
    if manquantes:
        log.warning("[load] %s : colonnes absentes du fichier %s (valeurs NULL)", path.name, manquantes)

    con.execute(f"DELETE FROM {table} WHERE _annee = ?", [annee])
    con.execute(
        f"""INSERT INTO {table} BY NAME
            SELECT {select}, ?::INTEGER AS _annee, ? AS _fichier_source, ? AS _sha256,
                   now()::TIMESTAMP AS _charge_le, ? AS _run_id
            FROM _brut""",
        [annee, path.name, sha, run_id],
    )
    n = con.execute(f"SELECT count(*) FROM {table} WHERE _annee = ?", [annee]).fetchone()[0]
    log.info("[load] %-26s %8s lignes (encodage %s)", table, f"{n:,}", encodage)
    return n


def run(cfg: Config, con: duckdb.DuckDBPyConnection, run_id: str) -> dict[str, int]:
    manifeste = json.loads((cfg.landing_dir / "manifest.json").read_text("utf-8"))
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    comptes = {}
    for entite, info in manifeste.items():
        comptes[entite] = charger_fichier(
            con, entite, cfg.landing_dir / f"{entite}.csv", cfg.annee, info["sha256"], run_id)
    return comptes
