from __future__ import annotations

import duckdb
import pytest

from pipeline import runner
from pipeline.extract import identifier_entite
from pipeline.load import detecter_encodage
from pipeline.quality import QualiteBloquante
from tests.conftest import ecrire_jeu


def requete(cfg, sql):
    with duckdb.connect(str(cfg.warehouse_path), read_only=True) as con:
        return con.execute(sql).fetchall()


# ------------------------------------------------------------------ extract
@pytest.mark.parametrize("nom, annee, attendu", [
    ("Caract_2024.csv", 2024, "caracteristiques"),
    ("caract-2024.csv", 2024, "caracteristiques"),
    ("carcteristiques-2022.csv", 2022, "caracteristiques"),   # vraie faute de frappe du producteur
    ("Usagers_2024.csv", 2024, "usagers"),
    ("vehicules-2024.csv", 2024, "vehicules"),
    ("vehicules-immatricule-baac-2024.csv", 2024, None),       # autre jeu de données
    ("lieux-2023.csv", 2024, None),                             # mauvaise année
])
def test_identifier_entite(nom, annee, attendu):
    assert identifier_entite(nom, annee) == attendu


def test_detecter_encodage(tmp_path):
    f = tmp_path / "latin.csv"
    f.write_bytes("Num_Acc;adr\n1;Allée\n".encode("latin-1"))
    assert detecter_encodage(f) == "latin-1"


def test_colonne_obligatoire_absente(cfg):
    (cfg.source_dir / "usagers-2024.csv").write_text('"Num_Acc";"id_usager"\n"1";"2"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="grav"):
        runner.executer(cfg)


# ------------------------------------------------------------------ bout en bout
def test_pipeline_complet(cfg):
    res = runner.executer(cfg)
    assert res["statut"] == "SUCCÈS"
    assert res["volumes"]["bronze"]["lieux"] == 4
    assert res["volumes"]["silver"]["lieux"] == 3           # dédoublonnage
    assert res["volumes"]["silver"]["quarantaine"] == 0


def test_identifiants_avec_espace_insecable(cfg):
    runner.executer(cfg)
    assert requete(cfg, "SELECT min(id_vehicule) FROM silver.vehicules") == [(155781756,)]


def test_valeur_parasite_et_dedoublonnage_lieux(cfg):
    runner.executer(cfg)
    (catr, nbv, vma, aberrante, nb) = requete(cfg, """
        SELECT catr, nbv, vma, vma_aberrante, nb_lieux_declares
        FROM silver.lieux WHERE num_acc = 202400000002""")[0]
    assert catr == 2            # la nationale est gardée plutôt que la voie communale
    assert nb == 2
    assert vma is None and aberrante   # 900 km/h -> NULL, mais tracé
    assert nbv == 2             # la ligne '#VALEURMULTI' a été écartée par le dédoublonnage...
    # ... mais le contrôle S11, mesuré sur bronze, l'a bien comptée
    assert requete(cfg, "SELECT nb_ko FROM audit.controles_qualite WHERE code = 'S11'") == [(1,)]


def test_coordonnees(cfg):
    runner.executer(cfg)
    lignes = dict(requete(cfg, "SELECT num_acc, coord_valide FROM silver.caracteristiques"))
    assert lignes[202400000001] is True     # '47,56' converti
    assert lignes[202400000002] is False    # (0, 0) hors France
    assert lignes[202400000003] is True     # Guadeloupe acceptée


def test_codes_inconnus_deviennent_null(cfg):
    runner.executer(cfg)
    assert requete(cfg, "SELECT senc FROM silver.vehicules WHERE id_vehicule = 155781757") == [(None,)]
    assert requete(cfg, "SELECT sexe, trajet FROM silver.usagers WHERE id_usager = 203988577") == [(None, None)]


def test_fait_accidents(cfg):
    runner.executer(cfg)
    assert requete(cfg, """SELECT nb_vehicules, nb_usagers, nb_tues, nb_blesses_hospitalises,
                                  indice_gravite, gravite_accident
                           FROM gold.fact_accidents WHERE num_acc = 202400000001""") == \
        [(2, 2, 1, 1, 110, "Mortel")]


def test_idempotence(cfg):
    runner.executer(cfg)
    avant = requete(cfg, "SELECT count(*) FROM silver.usagers")
    runner.executer(cfg)                       # 2e exécution identique
    assert requete(cfg, "SELECT count(*) FROM silver.usagers") == avant
    assert requete(cfg, "SELECT count(*) FROM bronze.usagers") == avant


def test_controle_bloquant_arrete_le_pipeline(cfg, tmp_path):
    ecrire_jeu(cfg.source_dir, orphelin=True)
    with pytest.raises(QualiteBloquante, match="S14"):
        runner.executer(cfg)
    # la ligne n'est pas perdue : elle est en quarantaine avec son motif
    assert requete(cfg, "SELECT table_source, motif FROM silver.quarantaine") == \
        [("usagers", "accident absent ou inconnu dans caracteristiques")]
    # l'échec est historisé, et la couche gold n'a pas été publiée
    assert requete(cfg, "SELECT statut, etape_en_echec FROM audit.executions") == [("ÉCHEC", "silver")]
    assert requete(cfg, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'gold'") == [(0,)]
