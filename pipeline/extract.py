"""EXTRACT : récupérer les fichiers sources et les déposer, intacts, en zone d'atterrissage.

Deux sources possibles :
  * un dossier local (--source) ;
  * l'API data.gouv.fr (--download).

Idempotence : un manifeste (manifest.json) garde l'empreinte SHA-256 de chaque fichier.
Relancer l'extraction sur un fichier inchangé ne fait rien ; un fichier modifié est
signalé et remplacé.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

from .config import DATASET_API, ENTITES, Config

log = logging.getLogger(__name__)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def identifier_entite(nom_fichier: str, annee: int) -> str | None:
    """Renvoie 'usagers', 'lieux'... si le nom correspond à une table BAAC de l'année."""
    nom = nom_fichier.lower()
    if str(annee) not in nom or not nom.endswith(".csv"):
        return None
    for entite, motif in ENTITES.items():
        if re.match(motif, nom):
            return entite
    return None


def _lister_local(cfg: Config) -> dict[str, Path]:
    if cfg.source_dir is None or not cfg.source_dir.is_dir():
        raise FileNotFoundError(f"Dossier source introuvable : {cfg.source_dir}")
    trouves: dict[str, Path] = {}
    for p in sorted(cfg.source_dir.iterdir()):
        entite = identifier_entite(p.name, cfg.annee)
        if entite and entite not in trouves:
            trouves[entite] = p
    return trouves


def _telecharger(cfg: Config, dest_tmp: Path) -> dict[str, Path]:
    import requests  # import local : inutile si on lit un dossier

    meta = requests.get(DATASET_API, timeout=30)
    meta.raise_for_status()
    trouves: dict[str, Path] = {}
    for res in meta.json()["resources"]:
        entite = identifier_entite(res["title"], cfg.annee)
        if not entite or entite in trouves:
            continue
        cible = dest_tmp / res["title"]
        log.info("Téléchargement %s", res["title"])
        with requests.get(res["url"], stream=True, timeout=120) as r:
            r.raise_for_status()
            with cible.open("wb") as f:
                for bloc in r.iter_content(1 << 20):
                    f.write(bloc)
        trouves[entite] = cible
    return trouves


def run(cfg: Config) -> dict[str, Path]:
    cfg.landing_dir.mkdir(parents=True, exist_ok=True)
    manifeste_path = cfg.landing_dir / "manifest.json"
    manifeste = json.loads(manifeste_path.read_text("utf-8")) if manifeste_path.exists() else {}

    tmp = cfg.landing_dir / "_tmp"
    tmp.mkdir(exist_ok=True)
    try:
        sources = _telecharger(cfg, tmp) if cfg.download else _lister_local(cfg)
        manquantes = set(ENTITES) - set(sources)
        if manquantes:
            raise FileNotFoundError(f"Fichiers absents pour {cfg.annee} : {sorted(manquantes)}")

        resultat: dict[str, Path] = {}
        for entite, src in sources.items():
            empreinte = sha256(src)
            cible = cfg.landing_dir / f"{entite}.csv"
            ancien = manifeste.get(entite, {})
            if cible.exists() and ancien.get("sha256") == empreinte:
                log.info("[extract] %-16s inchangé, ignoré", entite)
            else:
                if ancien:
                    log.warning("[extract] %-16s a changé depuis la dernière extraction", entite)
                shutil.copy2(src, cible)
                manifeste[entite] = {
                    "fichier_source": src.name,
                    "sha256": empreinte,
                    "octets": cible.stat().st_size,
                    "extrait_le": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
                log.info("[extract] %-16s copié (%s octets)", entite, f"{cible.stat().st_size:,}")
            resultat[entite] = cible
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    manifeste_path.write_text(json.dumps(manifeste, indent=2, ensure_ascii=False), "utf-8")
    return resultat
