"""Point d'entrée en ligne de commande.

Exemples :
    python -m pipeline run --annee 2024 --source "chemin/vers/les/csv"
    python -m pipeline run --annee 2023 --download
    python -m pipeline run --annee 2024 --etapes silver,gold     # rejouer sans réextraire
    python -m pipeline statut                                    # dernières exécutions + qualité
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .config import Config
from .runner import ETAPES, configurer_logs, connecter, executer


def main(argv: list[str] | None = None) -> int:
    # La console Windows (cp1252) ne sait pas afficher les accents ni les cadres des tableaux DuckDB
    for flux in (sys.stdout, sys.stderr):
        if hasattr(flux, "reconfigure"):
            flux.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(prog="pipeline", description="Pipeline ELT des accidents de la route (BAAC)")
    p.add_argument("--data-dir", type=Path, help="dossier de travail (défaut : ./data)")
    sous = p.add_subparsers(dest="commande", required=True)

    r = sous.add_parser("run", help="exécuter le pipeline")
    r.add_argument("--annee", type=int, default=2024)
    src = r.add_mutually_exclusive_group()
    src.add_argument("--source", type=Path, help="dossier local contenant les CSV BAAC")
    src.add_argument("--download", action="store_true", help="télécharger depuis data.gouv.fr")
    r.add_argument("--etapes", default=",".join(ETAPES),
                   help=f"étapes à exécuter, séparées par des virgules (défaut : {','.join(ETAPES)})")

    sous.add_parser("statut", help="afficher les dernières exécutions et contrôles qualité")
    args = p.parse_args(argv)

    cfg = Config()
    if args.data_dir:
        cfg.data_dir = args.data_dir
    configurer_logs(cfg)

    if args.commande == "statut":
        con = connecter(cfg)
        a_controles = con.execute("SELECT count(*) FROM information_schema.tables WHERE "
                                  "table_schema='audit' AND table_name='controles_qualite'").fetchall()[0][0]
        con.sql("SELECT run_id, annee, statut, duree_s, etape_en_echec, erreur "
                "FROM audit.executions ORDER BY debut DESC LIMIT 10").show(max_width=200)
        if a_controles:
            con.sql("SELECT code, statut, gravite, nb_ko, total, pct_ko, description "
                    "FROM audit.controles_qualite "
                    "WHERE run_id = (SELECT max(run_id) FROM audit.controles_qualite) "
                    "ORDER BY code").show(max_width=200, max_rows=50)
        con.close()
        return 0

    etapes = [e.strip() for e in args.etapes.split(",") if e.strip()]
    cfg.annee, cfg.source_dir, cfg.download = args.annee, args.source, args.download
    if "extract" in etapes and not (args.source or args.download):
        p.error("l'étape extract demande --source <dossier> ou --download")
    try:
        executer(cfg, etapes)
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
