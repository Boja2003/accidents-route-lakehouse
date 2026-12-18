"""Configuration centrale du pipeline.

Tout ce qui dépend de l'environnement (chemins, année, source) passe par ici :
le code métier ne contient aucun chemin en dur.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent

# Les 4 tables BAAC et le motif qui reconnaît leur fichier, quelle que soit l'année
# (2022 : "carcteristiques-2022.csv", 2024 : "Caract_2024.csv" ou "caract-2024.csv"...).
ENTITES: dict[str, str] = {
    "caracteristiques": r"^car[a-z]*[-_]",
    "lieux": r"^lieux[-_]",
    "usagers": r"^usagers[-_]",
    "vehicules": r"^vehicules[-_]\d",   # exclut "vehicules-immatricules-baac"
}

# Contrat de schéma : colonnes utilisées par la couche silver.
# Une colonne absente du fichier est ajoutée vide (avec un avertissement) ; une colonne
# OBLIGATOIRE absente arrête le chargement, car aucune analyse n'aurait de sens sans elle.
COLONNES_ATTENDUES: dict[str, list[str]] = {
    "caracteristiques": ["num_acc", "jour", "mois", "an", "hrmn", "lum", "dep", "com", "agg",
                         "int", "atm", "col", "adr", "lat", "long"],
    "lieux": ["num_acc", "catr", "voie", "circ", "nbv", "vosp", "prof", "plan", "larrout",
              "surf", "infra", "situ", "vma"],
    "vehicules": ["num_acc", "id_vehicule", "num_veh", "senc", "catv", "obs", "obsm", "choc",
                  "manv", "motor", "occutc"],
    "usagers": ["num_acc", "id_usager", "id_vehicule", "num_veh", "place", "catu", "grav", "sexe",
                "an_nais", "trajet", "secu1", "secu2", "secu3", "locp", "actp", "etatp"],
}
COLONNES_OBLIGATOIRES: dict[str, list[str]] = {
    "caracteristiques": ["num_acc", "jour", "mois", "an"],
    "lieux": ["num_acc"],
    "vehicules": ["num_acc", "id_vehicule"],
    "usagers": ["num_acc", "id_usager", "grav"],
}

DATASET_API = (
    "https://www.data.gouv.fr/api/1/datasets/"
    "bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2024/"
)


@dataclass
class Config:
    annee: int = 2024
    data_dir: Path = field(default_factory=lambda: Path(os.getenv("BAAC_DATA_DIR", PROJECT_DIR / "data")))
    source_dir: Path | None = None        # dossier local contenant les CSV bruts
    download: bool = False                # sinon : télécharger depuis data.gouv.fr

    @property
    def landing_dir(self) -> Path:
        """Zone d'atterrissage : copie exacte des fichiers sources, partitionnée par année."""
        return self.data_dir / "landing" / f"annee={self.annee}"

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse.duckdb"

    @property
    def export_dir(self) -> Path:
        return self.data_dir / "export"

    @property
    def log_dir(self) -> Path:
        return self.data_dir / "logs"
