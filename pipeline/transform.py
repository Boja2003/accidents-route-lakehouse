"""TRANSFORM : le « T » de ELT, exécuté en SQL dans l'entrepôt.

  * silver : une requête SELECT par table (sql/silver/<table>.sql). Ce module la matérialise
    de façon idempotente pour l'année traitée : on supprime la partition puis on la réinsère ;
  * gold   : scripts SQL complets (sql/gold/*.sql) qui reconstruisent le modèle en étoile.

Garder le SQL dans des fichiers séparés le rend lisible, testable et relisible par un
analyste qui ne lit pas Python.
"""
from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from . import referentiels

log = logging.getLogger(__name__)
SQL_DIR = Path(__file__).parent / "sql"

# Ordre imposé : lieux, véhicules et usagers vérifient que l'accident existe en silver.
TABLES_SILVER = ["caracteristiques", "lieux", "vehicules", "usagers", "quarantaine"]


def lire_sql(chemin: Path, annee: int | None = None) -> str:
    sql = chemin.read_text("utf-8")
    if annee is not None:
        sql = sql.replace("{{annee}}", str(int(annee)))   # int() : aucune injection possible
    return sql


def materialiser(con: duckdb.DuckDBPyConnection, table: str, select_sql: str, annee: int) -> int:
    """Remplace la partition `annee` de silver.<table> par le résultat de la requête."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE _nouveau AS {select_sql}")
    con.execute(f"CREATE TABLE IF NOT EXISTS silver.{table} AS SELECT * FROM _nouveau LIMIT 0")
    con.execute(f"DELETE FROM silver.{table} WHERE annee = ?", [annee])
    con.execute(f"INSERT INTO silver.{table} BY NAME SELECT * FROM _nouveau")
    con.execute("DROP TABLE _nouveau")
    return con.execute(f"SELECT count(*) FROM silver.{table} WHERE annee = ?", [annee]).fetchone()[0]


def run_silver(con: duckdb.DuckDBPyConnection, annee: int) -> dict[str, int]:
    con.execute("CREATE SCHEMA IF NOT EXISTS silver")
    con.execute(lire_sql(SQL_DIR / "silver" / "00_macros.sql"))
    referentiels.charger(con)
    comptes = {}
    con.execute("BEGIN TRANSACTION")     # tout ou rien : pas de silver à moitié écrit
    try:
        for table in TABLES_SILVER:
            sql = lire_sql(SQL_DIR / "silver" / f"{table}.sql", annee)
            comptes[table] = materialiser(con, table, sql, annee)
            log.info("[silver] %-26s %8s lignes", f"silver.{table}", f"{comptes[table]:,}")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return comptes


def run_gold(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    con.execute(lire_sql(SQL_DIR / "silver" / "00_macros.sql"))   # tranche_horaire()
    con.execute("BEGIN TRANSACTION")
    try:
        for script in sorted((SQL_DIR / "gold").glob("*.sql")):
            con.execute(lire_sql(script))
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    comptes = {}
    for (table,) in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='gold' "
            "ORDER BY table_name").fetchall():
        comptes[table] = con.execute(f"SELECT count(*) FROM gold.{table}").fetchone()[0]
        log.info("[gold]   %-26s %8s lignes", f"gold.{table}", f"{comptes[table]:,}")
    return comptes
