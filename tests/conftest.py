"""Jeu de données miniature, écrit à la main pour reproduire les pièges des vrais fichiers BAAC."""
from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.config import Config

NBSP = " "   # espace insécable : séparateur de milliers des identifiants 2024


def _csv(path: Path, entete: list[str], lignes: list[list[str]]) -> None:
    def q(v: str) -> str:
        return '"' + v + '"'
    texte = ";".join(map(q, entete)) + "\n" + "\n".join(";".join(map(q, l)) for l in lignes) + "\n"
    path.write_text(texte, encoding="utf-8")


def ecrire_jeu(dossier: Path, orphelin: bool = False) -> Path:
    dossier.mkdir(parents=True, exist_ok=True)
    _csv(dossier / "Caract_2024.csv",
         ["Num_Acc", "jour", "mois", "an", "hrmn", "lum", "dep", "com", "agg", "int", "atm", "col", "adr", "lat", "long"],
         [["202400000001", "25", "03", "2024", "07:40", "2", "70", "70285", "1", "1", "5", "1", "D438", "47,56277000", "6,75832000"],
          ["202400000002", "20", "03", "2024", "15:05", "1", "21", "21054", "2", "3", "7", "6", "RUE X", "0,00000000", "0,00000000"],
          ["202400000003", "06", "07", "2024", "23:10", "5", "971", "97101", "2", "1", "1", "3", "", "16,25", " -61,55"]])
    _csv(dossier / "lieux-2024.csv",
         ["Num_Acc", "catr", "voie", "circ", "nbv", "vosp", "prof", "plan", "lartpc", "larrout", "surf", "infra", "situ", "vma"],
         [["202400000001", "3", "D438", "2", "2", "0", "1", "2", "", "7", "1", "0", "1", "90"],
          # accident 2 : deux voies déclarées, on doit garder la nationale (catr = 2)
          ["202400000002", "4", "RUE X", "2", "#VALEURMULTI", "0", "1", "1", "", " -1", "9", "0", "1", "30"],
          ["202400000002", "2", "N7", "2", "2", "0", "1", "1", "", " -1", "2", "0", "1", "900"],
          ["202400000003", "4", "", "2", "2", "0", "1", "1", "", " -1", "1", "0", "1", "50"]])
    _csv(dossier / "vehicules-2024.csv",
         ["Num_Acc", "id_vehicule", "num_veh", "senc", "catv", "obs", "obsm", "choc", "manv", "motor", "occutc"],
         [["202400000001", f"155{NBSP}781{NBSP}758", "A01", "1", "7", "0", "2", "1", "13", "1", ""],
          ["202400000001", f"155{NBSP}781{NBSP}759", "B01", "2", "33", "0", "2", "2", "21", "0", ""],
          ["202400000002", f"155{NBSP}781{NBSP}757", "A01", "0", "7", "0", "1", "3", "15", "1", ""],
          ["202400000003", f"155{NBSP}781{NBSP}756", "A01", "3", "1", "9", "1", "1", "1", "5", ""]])
    usagers = [
        ["202400000001", f"203{NBSP}988{NBSP}581", f"155{NBSP}781{NBSP}758", "A01", "1", "1", "3", "1", "2003", "2"],
        ["202400000001", f"203{NBSP}988{NBSP}582", f"155{NBSP}781{NBSP}759", "B01", "1", "1", "2", "1", "1997", "4"],
        ["202400000002", f"203{NBSP}988{NBSP}579", f"155{NBSP}781{NBSP}757", "A01", "10", "3", "4", "2", "", "0"],
        ["202400000003", f"203{NBSP}988{NBSP}577", f"155{NBSP}781{NBSP}756", "A01", "1", "1", "4", " -1", "1980", " -1"],
    ]
    if orphelin:   # usager rattaché à un accident absent de caract
        usagers.append(["202499999999", f"203{NBSP}000{NBSP}000", f"155{NBSP}000{NBSP}000", "A01", "1", "1", "4", "1", "1990", "1"])
    _csv(dossier / "usagers-2024.csv",
         ["Num_Acc", "id_usager", "id_vehicule", "num_veh", "place", "catu", "grav", "sexe", "an_nais", "trajet"], usagers)
    # fichier parasite qui ne doit PAS être pris pour la table vehicules
    (dossier / "vehicules-immatricule-baac-2024.csv").write_text("x\n1\n", encoding="utf-8")
    return dossier


@pytest.fixture
def cfg(tmp_path: Path) -> Config:
    return Config(annee=2024, data_dir=tmp_path / "data", source_dir=ecrire_jeu(tmp_path / "source"))
