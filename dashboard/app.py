"""Tableau de bord des accidents corporels de la route en 2024.

Il lit les tables gold exportées en Parquet par le pipeline (modèle en étoile)
et les interroge en SQL avec DuckDB, comme le ferait un outil de BI.

    streamlit run dashboard/app.py
"""
from __future__ import annotations

from pathlib import Path

import altair as alt
import duckdb
import streamlit as st

DATA = Path(__file__).parent / "data"
MAG, CYAN, GOLD, SOFT = "#ff2e7e", "#5ad1ff", "#ffc857", "#a3aed0"

st.set_page_config(page_title="Accidents de la route 2024", page_icon="🚦", layout="wide")
st.markdown(
    """<style>
    .block-container {padding-top: 2rem; max-width: 1280px;}
    [data-testid="stMetric"] {background: #0d1a3a; border: 1px solid #1d2d5c; border-radius: 14px; padding: 14px 18px;}
    [data-testid="stMetricValue"] {font-weight: 800;}
    h1 {letter-spacing: -0.02em;}
    </style>""",
    unsafe_allow_html=True,
)


@st.cache_resource
def connexion() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for f in DATA.glob("*.parquet"):
        con.execute(f"CREATE VIEW {f.stem} AS SELECT * FROM read_parquet('{f.as_posix()}')")
    con.execute(f"CREATE VIEW rapport_qualite AS SELECT * FROM read_csv('{(DATA / 'rapport_qualite.csv').as_posix()}', delim=';', header=true)")
    return con


con = connexion()


@st.cache_data
def q(sql: str, params: tuple = ()):
    return con.execute(sql, list(params)).df()


# ---------- filtres ----------
deps = q("SELECT DISTINCT dep FROM dim_geographie WHERE dep IS NOT NULL ORDER BY dep")["dep"].tolist()
with st.sidebar:
    st.header("Filtres")
    choix_dep = st.multiselect("Départements", deps, placeholder="Toute la France")
    choix_agg = st.radio("Zone", ["Toutes", "En agglomération", "Hors agglomération"])
    mois = st.slider("Mois", 1, 12, (1, 12))
    st.divider()
    st.caption(
        "Source : fichiers BAAC 2024, data.gouv.fr (Licence Ouverte). "
        "Données transformées par le pipeline de ce dépôt (bronze → silver → gold)."
    )

conds, params = ["d.mois BETWEEN ? AND ?"], [mois[0], mois[1]]
if choix_dep:
    conds.append(f"g.dep IN ({','.join('?' * len(choix_dep))})")
    params += choix_dep
if choix_agg != "Toutes":
    conds.append("c.agglomeration = ?")
    params.append(choix_agg)
WHERE = " AND ".join(conds)
P = tuple(params)

BASE = f"""
    FROM fact_accidents f
    JOIN dim_date d USING (date_key)
    JOIN dim_geographie g USING (geo_key)
    JOIN dim_conditions c USING (cond_key)
    WHERE {WHERE}
"""

# ---------- en-tête et indicateurs ----------
st.title("Accidents corporels de la route en France, 2024")
st.caption("Tableau de bord construit sur la couche gold du pipeline : un modèle en étoile interrogé en SQL avec DuckDB.")

k = q(f"""SELECT count(*) AS acc, sum(nb_tues) AS tues, sum(nb_blesses_hospitalises) AS hosp,
                 sum(nb_blesses_legers) AS legers, sum(nb_usagers) AS usagers {BASE}""", P).iloc[0]
acc = int(k["acc"] or 0)
c1, c2, c3, c4 = st.columns(4)
c1.metric("Accidents corporels", f"{acc:,}".replace(",", " "))
c2.metric("Personnes tuées", f"{int(k['tues'] or 0):,}".replace(",", " "))
c3.metric("Blessés hospitalisés", f"{int(k['hosp'] or 0):,}".replace(",", " "))
c4.metric("Tués pour 100 accidents", f"{(100 * (k['tues'] or 0) / acc if acc else 0):.1f}".replace(".", ","))

if not acc:
    st.info("Aucun accident pour ces filtres.")
    st.stop()

onglets = st.tabs(["Quand et où", "Qui est touché", "Carte", "Qualité des données", "Le modèle"])

# ---------- quand et où ----------
with onglets[0]:
    g, d = st.columns([3, 2])
    with g:
        st.subheader("Accidents et tués par mois")
        m = q(f"""SELECT d.mois, any_value(d.mois_libelle) AS libelle, count(*) AS accidents, sum(nb_tues) AS tues
                  {BASE} GROUP BY d.mois ORDER BY d.mois""", P)
        base = alt.Chart(m).encode(x=alt.X("libelle:N", sort=alt.SortField("mois"), title=None))
        barres = base.mark_bar(color="#1f3a80", cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
            y=alt.Y("accidents:Q", title="Accidents"), tooltip=["libelle", "accidents", "tues"])
        ligne = base.mark_line(color=MAG, point=True, strokeWidth=3).encode(
            y=alt.Y("tues:Q", title="Tués", axis=alt.Axis(titleColor=MAG)))
        st.altair_chart(alt.layer(barres, ligne).resolve_scale(y="independent"), use_container_width=True)
    with d:
        st.subheader("Départements les plus meurtriers")
        dep = q(f"""SELECT g.dep, sum(nb_tues) AS tues, count(*) AS accidents {BASE}
                    GROUP BY g.dep ORDER BY tues DESC LIMIT 12""", P)
        st.altair_chart(
            alt.Chart(dep).mark_bar(color=MAG, cornerRadiusTopRight=4, cornerRadiusBottomRight=4).encode(
                x=alt.X("tues:Q", title="Tués"), y=alt.Y("dep:N", sort="-x", title="Département"),
                tooltip=["dep", "tues", "accidents"]),
            use_container_width=True)

    st.subheader("Jour de la semaine × heure : quand surviennent les accidents")
    h = q(f"""SELECT d.jour_semaine, any_value(d.jour_libelle) AS jour, f.heure,
                     count(*) AS accidents, sum(nb_tues) AS tues
              {BASE} AND f.heure IS NOT NULL GROUP BY d.jour_semaine, f.heure""", P)
    st.altair_chart(
        alt.Chart(h).mark_rect(cornerRadius=3).encode(
            x=alt.X("heure:O", title="Heure"),
            y=alt.Y("jour:N", sort=alt.SortField("jour_semaine"), title=None),
            color=alt.Color("accidents:Q", scale=alt.Scale(range=["#0d1a3a", "#5b3bb5", MAG]), title="Accidents"),
            tooltip=["jour", "heure", "accidents", "tues"]).properties(height=260),
        use_container_width=True)

    a, b = st.columns(2)
    with a:
        st.subheader("Gravité selon la zone")
        z = q(f"""SELECT c.agglomeration AS zone, gravite_accident AS gravite, count(*) AS n,
                         CASE gravite_accident WHEN 'Léger' THEN 1 WHEN 'Grave' THEN 2 ELSE 3 END AS ordre
                  {BASE} GROUP BY ALL""", P)
        st.altair_chart(
            alt.Chart(z).mark_bar().encode(
                y=alt.Y("zone:N", title=None), x=alt.X("n:Q", stack="normalize", title="Part des accidents", axis=alt.Axis(format="%")),
                color=alt.Color("gravite:N", scale=alt.Scale(domain=["Léger", "Grave", "Mortel"], range=[CYAN, GOLD, MAG]), title="Gravité"),
                order=alt.Order("ordre:Q"),
                tooltip=["zone", "gravite", "n"]).properties(height=160),
            use_container_width=True)
    with b:
        st.subheader("Conditions météo")
        mt = q(f"""SELECT coalesce(c.meteo, 'Non renseigné') AS meteo, count(*) AS accidents,
                          round(100.0 * sum(nb_tues) / count(*), 1) AS tues_pour_100 {BASE}
                   GROUP BY ALL ORDER BY accidents DESC LIMIT 6""", P)
        st.dataframe(mt.rename(columns={"meteo": "Météo", "accidents": "Accidents", "tues_pour_100": "Tués / 100 accidents"}),
                     hide_index=True, use_container_width=True)

# ---------- usagers ----------
with onglets[1]:
    U = f"""FROM fact_usagers u
            JOIN fact_accidents f USING (num_acc)
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_geographie g ON g.geo_key = f.geo_key
            JOIN dim_conditions c ON c.cond_key = f.cond_key
            WHERE {WHERE}"""
    a, b = st.columns(2)
    with a:
        st.subheader("Tués par classe d'âge et sexe")
        ag = q(f"""SELECT coalesce(classe_age, 'Inconnu') AS classe_age, coalesce(sexe_libelle, 'Non renseigné') AS sexe,
                          sum(tue) AS tues {U} AND u.classe_age IS NOT NULL GROUP BY ALL""", P)
        st.altair_chart(
            alt.Chart(ag).mark_bar().encode(
                x=alt.X("classe_age:N", title=None), y=alt.Y("tues:Q", title="Tués"),
                color=alt.Color("sexe:N", scale=alt.Scale(range=[CYAN, MAG, SOFT]), title=None),
                xOffset="sexe:N", tooltip=["classe_age", "sexe", "tues"]),
            use_container_width=True)
    with b:
        st.subheader("Gravité par type d'usager")
        cu = q(f"""SELECT categorie_usager, gravite, count(*) AS n,
                          CASE gravite WHEN 'Indemne' THEN 1 WHEN 'Blessé léger' THEN 2
                                       WHEN 'Blessé hospitalisé' THEN 3 ELSE 4 END AS ordre {U}
                   AND categorie_usager IS NOT NULL AND gravite IS NOT NULL GROUP BY ALL""", P)
        st.altair_chart(
            alt.Chart(cu).mark_bar().encode(
                y=alt.Y("categorie_usager:N", title=None), x=alt.X("n:Q", stack="normalize", title=None, axis=alt.Axis(format="%")),
                color=alt.Color("gravite:N", scale=alt.Scale(domain=["Indemne", "Blessé léger", "Blessé hospitalisé", "Tué"],
                                                             range=["#2a3b70", CYAN, GOLD, MAG]), title=None),
                order=alt.Order("ordre:Q"),
                tooltip=["categorie_usager", "gravite", "n"]).properties(height=200),
            use_container_width=True)
    st.subheader("Motif du trajet des personnes tuées")
    tr = q(f"""SELECT coalesce(motif_trajet, 'Non renseigné') AS motif, sum(tue) AS tues {U} GROUP BY ALL ORDER BY tues DESC""", P)
    st.altair_chart(
        alt.Chart(tr).mark_bar(color=GOLD, cornerRadiusTopRight=4, cornerRadiusBottomRight=4).encode(
            x=alt.X("tues:Q", title="Tués"), y=alt.Y("motif:N", sort="-x", title=None), tooltip=["motif", "tues"]),
        use_container_width=True)

# ---------- carte ----------
with onglets[2]:
    st.subheader("Accidents mortels et graves géolocalisés")
    carte = q(f"""SELECT lat AS latitude, long AS longitude, gravite_accident {BASE}
                  AND coord_valide AND gravite_accident IN ('Mortel', 'Grave') AND NOT g.est_outre_mer""", P)
    carte["couleur"] = carte["gravite_accident"].map({"Mortel": "#ff2e7ecc", "Grave": "#ffc85766"})
    st.map(carte, latitude="latitude", longitude="longitude", color="couleur", size=180)
    st.caption(f"{len(carte):,} accidents affichés (métropole et Corse). Rose : mortel, jaune : grave. "
               "Les coordonnées hors des bornes de la France sont écartées par le pipeline (contrôle S10).".replace(",", " "))

# ---------- qualité ----------
with onglets[3]:
    st.subheader("Les 21 contrôles qualité de la dernière exécution")
    st.write("Un contrôle **BLOQUANT** en échec arrête le pipeline avant de publier la couche suivante. "
             "Une **ALERTE** est tracée sans bloquer. Tous les résultats sont historisés dans `audit.controles_qualite`.")
    rq = q("""SELECT code, couche, description, gravite, statut, nb_ko, total, pct_ko
              FROM rapport_qualite WHERE run_id = (SELECT max(run_id) FROM rapport_qualite) ORDER BY code""")
    ok = (rq["statut"] == "OK").sum()
    c1, c2, c3 = st.columns(3)
    c1.metric("Contrôles passants", f"{ok} / {len(rq)}")
    c2.metric("Bloquants", int((rq["gravite"] == "BLOQUANT").sum()))
    c3.metric("Alertes avec anomalies", int(((rq["gravite"] == "ALERTE") & (rq["nb_ko"] > 0)).sum()))
    anomalies = rq[rq["nb_ko"] > 0]
    st.altair_chart(
        alt.Chart(anomalies).mark_bar(color=GOLD, cornerRadiusTopRight=4, cornerRadiusBottomRight=4).encode(
            x=alt.X("nb_ko:Q", title="Lignes en anomalie"), y=alt.Y("description:N", sort="-x", title=None),
            tooltip=["code", "description", "nb_ko", "total", "pct_ko"]).properties(height=200),
        use_container_width=True)
    st.dataframe(rq, hide_index=True, use_container_width=True,
                 column_config={"pct_ko": st.column_config.NumberColumn("% KO", format="%.2f")})

# ---------- modèle ----------
with onglets[4]:
    st.subheader("Architecture médaillon et modèle en étoile")
    st.graphviz_chart("""
    digraph {
      rankdir=LR; bgcolor="transparent";
      node [shape=box style="rounded,filled" fontname="Helvetica" fontcolor="white" color="#1d2d5c" fillcolor="#0d1a3a"];
      edge [color="#a3aed0"];
      src [label="data.gouv.fr\\n4 CSV BAAC"];
      bronze [label="bronze\\ntout en texte, tracé" fillcolor="#8c5321"];
      silver [label="silver\\ntypé, nettoyé, dédoublonné" fillcolor="#5b6478"];
      q [label="quarantaine" fillcolor="#7a1240"];
      gold [label="gold\\nmodèle en étoile" fillcolor="#a8800f"];
      dash [label="ce tableau de bord\\nPower BI" fillcolor="#ff2e7e"];
      src -> bronze -> silver -> gold -> dash; silver -> q [style=dashed];
    }""")
    st.graphviz_chart("""
    graph {
      layout=neato; bgcolor="transparent"; overlap=false;
      node [shape=box style="rounded,filled" fontname="Helvetica" fontcolor="white" color="#1d2d5c" fillcolor="#0d1a3a"];
      edge [color="#a3aed0" penwidth=1.5];
      fa [label="fact_accidents\\n1 ligne = 1 accident" fillcolor="#ff2e7e" pos="0,0!"];
      fu [label="fact_usagers\\n1 ligne = 1 personne" fillcolor="#ff2e7e" pos="4,0!"];
      dd [label="dim_date" pos="-2,1.4!"]; dh [label="dim_heure" pos="-2.6,0!"];
      dg [label="dim_geographie" pos="-2,-1.4!"]; dc [label="dim_conditions" pos="0,-1.8!"];
      dr [label="dim_route" pos="0,1.8!"]; dv [label="dim_vehicule" pos="6.4,0!"];
      fa -- dd; fa -- dh; fa -- dg; fa -- dc; fa -- dr; fu -- fa; fu -- dv;
    }""")
    st.write("`dim_vehicule` est reliée à `fact_usagers` et non à `fact_accidents` : un accident implique plusieurs "
             "véhicules, et une jointure directe dupliquerait les accidents.")
