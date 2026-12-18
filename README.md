# Accidents de la route en France : pipeline médaillon, de DuckDB à Databricks

Pipeline Python + SQL qui transforme les 4 fichiers open data des accidents corporels
(BAAC, data.gouv.fr) en un **modèle en étoile** prêt pour la BI, selon une architecture
**médaillon** (bronze → silver → gold). Il a été construit sur l'année 2024 et il est paramétrable par année.

Le dépôt contient deux versions du même pipeline :

| | Version locale (racine du dépôt) | Version Databricks ([`databricks/`](databricks/)) |
|---|---|---|
| Moteur | DuckDB, en SQL | PySpark et Spark SQL sur Databricks |
| Stockage | Base DuckDB et export Parquet | Tables Delta dans Unity Catalog |
| Données | 2024 | 2023 |
| Points forts | 21 contrôles qualité bloquants ou en alerte, quarantaine, audit des exécutions, idempotence, 17 tests et CI | replaceWhere par année, time travel et RESTORE, contrôles historisés, quarantaine, MERGE, SCD de type 2, OPTIMIZE / ZORDER |

## Démo

**Tableau de bord** : _lien Streamlit à ajouter après le déploiement_. Il interroge en SQL (DuckDB) la couche gold exportée en Parquet ; le code est dans [`dashboard/app.py`](dashboard/app.py).

![Vue d'ensemble du tableau de bord](docs/img/dashboard-vue-ensemble.png)

| | |
|---|---|
| ![Jour × heure, zone, météo](docs/img/dashboard-heatmap.png) | ![Victimes par âge, sexe et type d'usager](docs/img/dashboard-usagers.png) |
| ![Carte des accidents graves et mortels](docs/img/dashboard-carte.png) | ![Rapport des contrôles qualité](docs/img/dashboard-qualite.png) |

**Une exécution complète du pipeline, puis les tests :**

![Exécution du pipeline et des tests](docs/img/pipeline-execution.png)

Ce projet fait suite à mon TP *Data Integration & Applications* (EFREI). Le TP comportait
le profilage qualité (partie 1) et la conception du modèle (partie 2, sur papier). Ce dépôt
**met en œuvre** cette conception sous forme de pipeline exécutable, testé et rejouable.

## Résultat sur 2024

| Couche | Table | Lignes |
|---|---|---|
| bronze | caracteristiques / lieux / vehicules / usagers | 54 402 / 70 248 / 92 678 / 125 187 |
| silver | caracteristiques / lieux (dédoublonnée) / vehicules / usagers | 54 402 / 54 402 / 92 678 / 125 187 |
| gold | fact_accidents / fact_usagers | 54 402 / 125 187 |
| gold | dim_date, dim_heure, dim_geographie, dim_conditions, dim_route, dim_vehicule | 366, 25, 11 285, 2 485, 324, 92 678 |

Le pipeline complet s'exécute en environ 4 secondes. Les 21 contrôles qualité passent. Les alertes mesurées sont :
- 435 coordonnées GPS hors bornes ;
- 50 valeurs `#VALEURMULTI` dans `nbv` ;
- 56 vitesses aberrantes (jusqu'à 900 km/h) ;
- 2,06 % d'âges incalculables.

## Architecture

```mermaid
flowchart LR
    A[data.gouv.fr<br/>ou dossier local] -->|extract<br/>SHA-256, manifeste| B[landing/<br/>annee=2024]
    B -->|load<br/>tout en texte| C[(bronze)]
    C -->|SQL : typage, nettoyage,<br/>dédoublonnage, enrichissement| D[(silver)]
    C -.->|lignes rejetées| Q[(silver.quarantaine)]
    D -->|contrôles BLOQUANTS| E[(gold<br/>modèle en étoile)]
    E -->|Parquet| F[Power BI<br/>tableau de bord Streamlit]
    D & E -.-> G[(audit<br/>exécutions + qualité)]
```

**Pourquoi ELT et pas ETL ?** Les données brutes sont d'abord chargées telles quelles dans l'entrepôt
(DuckDB), puis transformées **en SQL dans l'entrepôt**. On garde donc toujours la donnée d'origine
(bronze) pour rejouer ou auditer, et les transformations restent lisibles par quiconque connaît SQL.
C'est le même principe que Databricks, Snowflake ou BigQuery. DuckDB joue ici le rôle de
l'entrepôt, gratuitement et en local.

### Étapes

| Étape | Module | Rôle |
|---|---|---|
| extract | `pipeline/extract.py` | Copie (ou télécharge via l'API data.gouv.fr) les 4 CSV, reconnaît les noms de fichiers d'une année à l'autre, et tient un manifeste SHA-256 : un fichier inchangé n'est pas retraité. |
| load | `pipeline/load.py` | Bronze : charge tout en `VARCHAR`, harmonise les noms de colonnes, ajoute les colonnes techniques (`_annee`, `_fichier_source`, `_sha256`, `_run_id`), applique un **contrat de schéma** et gère l'**évolution de schéma**. |
| silver | `pipeline/sql/silver/*.sql` | Typage tolérant (`TRY_CAST`), codes sentinelles en `NULL`, coordonnées, dates, dédoublonnage de `lieux`, enrichissements (âge, tranche horaire, indicateurs de gravité), quarantaine. |
| gold | `pipeline/sql/gold/*.sql` | Modèle en étoile reconstruit à partir de silver, avec les libellés issus du référentiel `ref.libelles`. |
| qualité | `pipeline/quality.py` | 21 contrôles historisés. Un contrôle **BLOQUANT** en échec arrête le pipeline **avant** la publication de la couche suivante. |
| export | `pipeline/export.py` | Gold en Parquet (`data/export/`) et rapport qualité en CSV. |

### Modèle gold

![Architecture médaillon et modèle en étoile](docs/img/dashboard-modele.png)

- `fact_accidents` (grain : un accident) contient :
  - les clés `date_key`, `heure`, `geo_key`, `cond_key` et `route_key` ;
  - les mesures `nb_vehicules`, `nb_usagers`, `nb_tues`, `nb_blesses_hospitalises`, `nb_blesses_legers` et `nb_pietons` ;
  - `indice_gravite` (100 × tués + 10 × hospitalisés + légers) et `gravite_accident`.
- `fact_usagers` (grain : une personne) relie l'accident, le véhicule, l'âge, la gravité et le motif de trajet.
- Dimensions :
  - `dim_date` ;
  - `dim_heure` (tranche horaire) ;
  - `dim_geographie` (département, commune) ;
  - `dim_conditions` (dimension « fourre-tout » qui regroupe éclairage, météo, agglomération, intersection, collision et surface) ;
  - `dim_route` (catégorie, régime de circulation, classe de vitesse) ;
  - `dim_vehicule` (famille de véhicule, motorisation).

> **Correction par rapport au schéma du TP** : `dim_vehicle` était reliée directement à
> `fact_accidents`. Or un accident implique plusieurs véhicules, ce qui pose un problème de granularité :
> les jointures dupliquaient les accidents. Elle est maintenant reliée à `fact_usagers`.

## Règles de transformation (silver)

| Problème constaté au profilage | Règle appliquée |
|---|---|
| `-1`, `''`, `N/A` = « non renseigné » (valeurs manquantes déguisées) | → `NULL` (macro `nettoyer`) |
| `0` = « inconnu » pour `senc`, `manv`, `motor`, `trajet` | → `NULL`. Pour `obs`, `obsm` et `choc`, `0` signifie « aucun » et il est conservé |
| `#VALEURMULTI` dans `lieux.nbv` (reste d'export tableur) | `TRY_CAST` donne `NULL` au lieu de faire échouer le job, et le contrôle S11 compte ces valeurs |
| Identifiants `155 781 758` : le séparateur est une **espace insécable** (U+00A0) | Toutes les espaces Unicode sont supprimées avant la conversion en `BIGINT` |
| `lat` / `long` avec une virgule décimale | Virgule remplacée par un point, puis contrôle des bornes : métropole et Corse, ou outre-mer (dep `97x`). Hors bornes, la valeur devient `NULL` avec le drapeau `coord_valide` |
| `vma` à 900 km/h, 0 ou -1 | Valeur gardée seulement entre 5 et 130 km/h, sinon `NULL`, avec le drapeau `vma_aberrante` |
| `lieux` : 70 248 lignes pour 54 402 accidents (une ligne par voie) | On garde la voie principale (`catr` le plus petit, puis `vma` la plus haute) et on conserve `nb_lieux_declares` |
| `hrmn` au format `07:40` ou `740` selon l'année | Extraction des chiffres, puis heure et minute validées |
| `an_nais` absent ou implausible | `age` = année − an_nais si le résultat est entre 0 et 110, sinon `NULL`, et calcul de `classe_age` |
| Lignes orphelines (accident inconnu) ou clé illisible | Placées dans `silver.quarantaine` avec le motif et la ligne brute en JSON. **Aucune ligne n'est supprimée sans laisser de trace** |
| `lartpc` (≈ 100 % vide), `v1`, `v2`, `pr`, `pr1` | Non repris en silver, mais disponibles en bronze |

## Propriétés d'un pipeline « de production »

- **Idempotent** : relancer une année remplace sa partition (suppression puis insertion) sans créer de doublons. Le test `test_idempotence` le vérifie.
- **Atomique** : silver et gold s'écrivent dans une transaction. En cas d'erreur, rien n'est publié à moitié.
- **Observable** :
  - chaque exécution est tracée dans `audit.executions` (statut, durée, volumes, étape en échec, message d'erreur) ;
  - chaque contrôle est tracé dans `audit.controles_qualite` ;
  - les logs sont écrits dans la console et dans `data/logs/pipeline.log`.
- **Rejouable** : on peut lancer chaque étape seule (`--etapes silver,gold`), et bronze conserve la donnée brute.
- **Testé** : 17 tests pytest s'exécutent sur un jeu miniature écrit pour reproduire les pièges réels (espace insécable, `#VALEURMULTI`, 900 km/h, doublons de `lieux`, coordonnées (0, 0), outre-mer, usager orphelin, colonne obligatoire absente). La CI GitHub Actions est dans `.github/workflows/ci.yml`.

## Installation et exécution (Windows / PowerShell)

```powershell
cd baac-pipeline
python -m pip install -r requirements.txt
```

Exécuter tout le pipeline à partir d'un dossier contenant les 4 CSV BAAC :

```powershell
python -m pipeline run --annee 2024 --source "chemin\vers\les\csv"
```

Ou télécharger directement une autre année depuis data.gouv.fr (non testé ici) :

```powershell
python -m pipeline run --annee 2023 --download
```

Rejouer seulement les transformations, sans réextraire :

```powershell
python -m pipeline run --annee 2024 --etapes silver,gold,export
```

Voir les dernières exécutions et le rapport qualité :

```powershell
python -m pipeline statut
```

Lancer les tests :

```powershell
python -m pytest
```

Interroger l'entrepôt en SQL : `python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb').sql('SELECT * FROM gold.fact_accidents LIMIT 5'))"`

**Power BI** : Obtenir les données > Parquet > `data/export/*.parquet`, puis relier
`fact_accidents` à ses dimensions par `date_key`, `heure`, `geo_key`, `cond_key` et `route_key`.

## Tableau de bord

Lancer le tableau de bord en local :

```powershell
python -m pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

Il lit les fichiers Parquet de [`dashboard/data/`](dashboard/data/) : une copie de la couche gold (environ 3 Mo),
versionnée pour que le tableau de bord se déploie sans relancer le pipeline. Après une nouvelle exécution :

```powershell
Copy-Item data/export/*.parquet, data/export/rapport_qualite.csv dashboard/data/
```

Déploiement sur Streamlit Community Cloud : nouveau déploiement depuis ce dépôt, fichier principal
`dashboard/app.py`. Le thème est défini dans `.streamlit/config.toml`.

## Version Databricks

Les notebooks de [`databricks/`](databricks/) reprennent le même pipeline sur Databricks (édition gratuite),
avec les fonctionnalités de Delta Lake qu'un entrepôt DuckDB n'offre pas. Ils s'importent tels quels :
Workspace > Import, puis choisir les fichiers `.py`.

| Notebook | Ce qu'il fait |
|---|---|
| `00_setup.py` | Crée le schéma `workspace.baac` et le volume Unity Catalog qui reçoit les CSV bruts. |
| `01_bronze.py` | Ingestion des 4 CSV en tables Delta partitionnées par année (`replaceWhere` : rejouer une année ne touche pas les autres), colonnes de traçabilité (`_metadata.file_path`, date d'ingestion). Démonstration de `DESCRIBE HISTORY`, du time travel (`VERSION AS OF`) et de `RESTORE` après une suppression simulée. |
| `02_silver.py` | Nettoyage et typage tolérant (valeurs sentinelles en `NULL`, `#VALEURMULTI` sans faire échouer le job, virgule décimale), dédoublonnage, contrôles qualité **historisés** dans `qualite_controles` et quarantaine des usagers invalides. |
| `03_gold.py` | Table de faits par usager, dimension date générée, indicateurs par département et par mois. Mise à jour incrémentale avec `MERGE`, dimension historisée **SCD de type 2**, puis `OPTIMIZE ... ZORDER BY` et `VACUUM`. |

Les notebooks prennent l'année en paramètre (widget `annee`) pour pouvoir être enchaînés dans un job Databricks.

<!-- Captures Databricks à ajouter dans docs/img/databricks/ :
     lignage Unity Catalog, DESCRIBE HISTORY + time travel, table qualite_controles,
     résultat du MERGE SCD 2 sur dim_departement, DESCRIBE DETAIL avant/après OPTIMIZE -->

## Arborescence

```
baac-pipeline/
├── pipeline/
│   ├── __main__.py        # ligne de commande
│   ├── runner.py          # orchestration, audit, logs
│   ├── config.py          # chemins, motifs de fichiers, contrat de schéma
│   ├── extract.py  load.py  transform.py  quality.py  export.py  referentiels.py
│   └── sql/
│       ├── silver/        # 00_macros + une requête par table
│       └── gold/          # dimensions puis faits
├── tests/                 # jeu miniature + 17 tests
├── dashboard/             # tableau de bord Streamlit + copie de la couche gold (Parquet)
├── databricks/            # les mêmes étapes en PySpark / Delta Lake
├── docs/img/              # captures de la démo
├── data/                  # généré : landing, warehouse.duckdb, export, logs (ignoré par git)
├── .streamlit/config.toml
└── .github/workflows/ci.yml
```

## Limites et pistes

- La couche gold est reconstruite entièrement à chaque exécution : c'est simple et cohérent pour environ 55 000 accidents par an. À plus gros volume, il faudrait passer à un chargement incrémental (`MERGE`).
- Les années antérieures à 2019 ont d'autres formats (coordonnées sans virgule, `an` sur 2 chiffres, départements sur 3 chiffres) : le pipeline les reconnaît en partie seulement.
- L'ordonnancement n'est pas inclus. En entreprise, ce serait un job Databricks (les notebooks de `databricks/` sont paramétrés pour cela), Azure Data Factory ou Airflow. En local, le Planificateur de tâches Windows suffit.
- Le fichier `vehicules-immatricule-baac-2024.csv` (âge et catégorie des véhicules) n'est pas intégré, car son identifiant ne correspond pas à celui des autres tables.

## Source des données

Bases de données annuelles des accidents corporels de la circulation routière (BAAC), ministère de l'Intérieur,
publiées sur [data.gouv.fr](https://www.data.gouv.fr/fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2023/)
sous Licence Ouverte. Les fichiers Parquet de `dashboard/data/` en sont dérivés.
