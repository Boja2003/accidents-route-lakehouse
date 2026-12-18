"""Orchestration : enchaîne les étapes, journalise et historise chaque exécution.

Étapes : extract -> load (bronze) -> silver -> qualité silver -> gold -> qualité gold -> export
Chaque exécution reçoit un run_id ; son statut, sa durée et ses volumes sont écrits dans
audit.executions. En cas d'échec, l'étape fautive et le message d'erreur y sont tracés.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime

import duckdb

from . import export, extract, load, quality, transform
from .config import Config

log = logging.getLogger("pipeline")

ETAPES = ["extract", "load", "silver", "gold", "export"]


def configurer_logs(cfg: Config) -> None:
    cfg.log_dir.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S")
    racine = logging.getLogger()
    racine.setLevel(logging.INFO)
    racine.handlers.clear()
    console = logging.StreamHandler()
    console.setFormatter(fmt)
    fichier = logging.FileHandler(cfg.log_dir / "pipeline.log", encoding="utf-8")
    fichier.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s %(message)s"))
    racine.addHandler(console)
    racine.addHandler(fichier)


def connecter(cfg: Config) -> duckdb.DuckDBPyConnection:
    cfg.data_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(cfg.warehouse_path))
    con.execute("CREATE SCHEMA IF NOT EXISTS audit")
    con.execute("""CREATE TABLE IF NOT EXISTS audit.executions (
        run_id VARCHAR PRIMARY KEY, annee INTEGER, etapes VARCHAR, debut TIMESTAMP, fin TIMESTAMP,
        duree_s DOUBLE, statut VARCHAR, etape_en_echec VARCHAR, erreur VARCHAR, volumes JSON)""")
    return con


def executer(cfg: Config, etapes: list[str] | None = None) -> dict:
    etapes = etapes or ETAPES
    inconnues = set(etapes) - set(ETAPES)
    if inconnues:
        raise ValueError(f"Étapes inconnues : {sorted(inconnues)} (possibles : {ETAPES})")

    run_id = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    con = connecter(cfg)
    debut = time.perf_counter()
    con.execute("INSERT INTO audit.executions (run_id, annee, etapes, debut, statut) VALUES (?,?,?,now(),'EN COURS')",
                [run_id, cfg.annee, ",".join(etapes)])
    log.info("=== Exécution %s | année %s | étapes %s", run_id, cfg.annee, etapes)

    volumes: dict = {}
    etape = None
    try:
        for etape in ETAPES:
            if etape not in etapes:
                continue
            t0 = time.perf_counter()
            if etape == "extract":
                volumes["extract"] = {k: str(v) for k, v in extract.run(cfg).items()}
            elif etape == "load":
                volumes["bronze"] = load.run(cfg, con, run_id)
            elif etape == "silver":
                volumes["silver"] = transform.run_silver(con, cfg.annee)
                quality.executer(con, "silver", cfg.annee, run_id)
            elif etape == "gold":
                volumes["gold"] = transform.run_gold(con)
                quality.executer(con, "gold", cfg.annee, run_id)
            elif etape == "export":
                export.run(cfg, con)
            log.info("--- étape %s terminée en %.1f s", etape, time.perf_counter() - t0)
        statut, erreur, etape = "SUCCÈS", None, None
    except Exception as e:  # on trace PUIS on relance : l'appelant voit l'échec (code retour 1)
        statut, erreur = "ÉCHEC", f"{type(e).__name__}: {e}"
        log.error("Échec à l'étape %s : %s", etape, erreur)
        raise
    finally:
        duree = round(time.perf_counter() - debut, 2)
        con.execute("""UPDATE audit.executions SET fin = now(), duree_s = ?, statut = ?,
                       etape_en_echec = ?, erreur = ?, volumes = ? WHERE run_id = ?""",
                    [duree, statut, etape, erreur, json.dumps(volumes, ensure_ascii=False), run_id])
        con.close()
        log.info("=== %s en %.1f s (run_id %s)", statut, duree, run_id)
    return {"run_id": run_id, "statut": statut, "volumes": volumes}
