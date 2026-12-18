"""Export : publier la couche gold en Parquet pour Power BI (ou tout autre outil de BI).

Parquet est un format colonnaire, compressé et typé : Power BI le lit nativement
(Obtenir les données > Parquet), sans perte de types contrairement au CSV.
"""
from __future__ import annotations

import logging

import duckdb

from .config import Config

log = logging.getLogger(__name__)


def run(cfg: Config, con: duckdb.DuckDBPyConnection) -> list[str]:
    cfg.export_dir.mkdir(parents=True, exist_ok=True)
    tables = [t for (t,) in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='gold' ORDER BY 1").fetchall()]
    for t in tables:
        cible = (cfg.export_dir / f"{t}.parquet").as_posix()
        con.execute(f"COPY gold.{t} TO '{cible}' (FORMAT parquet, COMPRESSION zstd)")
        log.info("[export] %s", cible)
    rapport = (cfg.export_dir / "rapport_qualite.csv").as_posix()
    con.execute(f"""COPY (SELECT * FROM audit.controles_qualite
                          WHERE run_id = (SELECT max(run_id) FROM audit.controles_qualite))
                    TO '{rapport}' (HEADER, DELIMITER ';')""")
    log.info("[export] %s", rapport)
    return tables
