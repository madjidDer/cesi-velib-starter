import streamlit as st
import pandas as pd
import plotly.express as px

from database import (
    load_current_stations,
    load_station_metrics
)


st.set_page_config(
    page_title="Vélib Real-Time Analytics",
    page_icon="🚲",
    layout="wide"
)

st.title("🚲 Vélib Real-Time Analytics")

st.caption(
    "CESI | Kafka · Spark Structured Streaming · MongoDB"
)


@st.fragment(run_every="30s")
def dashboard():

    try:
        df = load_current_stations()

    except Exception as error:
        st.error(f"Connexion MongoDB impossible : {error}")
        return

    if df.empty:
        st.warning("Aucune donnée disponible.")
        return

    df["collected_at"] = pd.to_datetime(
        df["collected_at"],
        utc=True
    )

    last_update = df["collected_at"].max()

    age_minutes = (
        pd.Timestamp.now(tz="UTC") - last_update
    ).total_seconds() / 60

    st.caption(
        "Dernière observation disponible : "
        + last_update.tz_convert(
            "Europe/Paris"
        ).strftime("%d/%m/%Y %H:%M:%S")
    )

    if age_minutes > 5:
        st.warning(
            f"Données en retard de {age_minutes:.1f} minutes. "
            "Vérifier le rattrapage du pipeline Spark."
        )

    # ==========================================
    # INDICATEURS GLOBAUX
    # ==========================================


    if "last_reported_at" in df:
        reported = pd.to_datetime(
            df["last_reported_at"],
            utc=True,
            errors="coerce"
        )

        source_age = (
            pd.Timestamp.now(tz="UTC") - reported
        ).dt.total_seconds() / 60

        st.caption(
            f"Ancienneté médiane des données API : "
            f"{source_age.median():.1f} minutes"
        )

    anomalies = df["occupancy_rate"].gt(100)

    if "capacity_anomaly" in df:
        anomalies = anomalies | df["capacity_anomaly"].eq(True)

    if anomalies.any():
        st.warning(
            f"{int(anomalies.sum())} stations présentent "
            "une capacité déclarée incohérente."
        )

        df.loc[anomalies, "occupancy_rate"] = float("nan")

    st.header("Vue globale du réseau")

    c1, c2, c3, c4, c5, c6 = st.columns(6)

    c1.metric(
        "Stations",
        len(df)
    )

    c2.metric(
        "Vélos disponibles",
        int(df["available_bikes"].sum())
    )

    c3.metric(
        "Places libres",
        int(df["available_docks"].sum())
    )

    c4.metric(
        "Stations vides",
        int(df["is_empty"].sum())
    )

    c5.metric(
        "Stations pleines",
        int(df["is_full"].sum())
    )

    c6.metric(
        "Stations opérationnelles",
        int(df["is_operational"].sum())
    )

    st.divider()

    # ==========================================
    # CARTE INTERACTIVE
    # ==========================================

    st.header("Carte des stations")

    def station_status(row):

        if row["is_operational"] != True:
            return "Non opérationnelle ou inconnue"

        if row["is_empty"]:
            return "Vide"

        if row["is_full"]:
            return "Pleine"

        if row["is_nearly_empty"]:
            return "Presque vide"

        if row["is_nearly_full"]:
            return "Presque pleine"

        return "Disponible"

    df["status"] = df.apply(
        station_status,
        axis=1
    )

    statuses = sorted(df["status"].unique())

    selected_statuses = st.multiselect(
        "Filtrer les stations",
        statuses,
        default=statuses
    )

    map_df = df[
        df["status"].isin(selected_statuses)
    ].dropna(
        subset=["latitude", "longitude"]
    )

    colors = {
        "Disponible": "#22c55e",
        "Vide": "#ef4444",
        "Presque vide": "#f59e0b",
        "Pleine": "#7c3aed",
        "Presque pleine": "#3b82f6",
        "Non opérationnelle ou inconnue": "#64748b"
    }

    fig_map = px.scatter_map(
        map_df,
        lat="latitude",
        lon="longitude",
        color="status",
        color_discrete_map=colors,
        hover_name="station_name",
        hover_data=[
            "available_bikes",
            "available_docks",
            "mechanical_bikes",
            "electric_bikes",
            "occupancy_rate"
        ],
        center={
            "lat": 48.8566,
            "lon": 2.3522
        },
        zoom=10,
        height=600
    )

    fig_map.update_layout(
        map_style="open-street-map",
        margin={
            "r": 0,
            "t": 0,
            "l": 0,
            "b": 0
        }
    )

    st.plotly_chart(
        fig_map,
        width="stretch"
    )

    st.divider()

    # ==========================================
    # TYPES DE VELOS ET ETAT DU RESEAU
    # ==========================================

    col1, col2 = st.columns(2)

    with col1:

        st.subheader("Répartition des vélos")

        bike_types = pd.DataFrame({
            "Type": [
                "Mécaniques",
                "Électriques"
            ],
            "Nombre": [
                df["mechanical_bikes"].sum(min_count=1),
                df["electric_bikes"].sum(min_count=1)
            ]
        }).dropna()

        fig_bikes = px.pie(
            bike_types,
            names="Type",
            values="Nombre",
            hole=0.45
        )

        st.plotly_chart(
            fig_bikes,
            width="stretch"
        )

    with col2:

        st.subheader("État des stations")

        status_counts = (
            df["status"]
            .value_counts()
            .rename_axis("Statut")
            .reset_index(name="Nombre")
        )

        fig_status = px.bar(
            status_counts,
            x="Statut",
            y="Nombre",
            color="Statut",
            color_discrete_map=colors
        )

        fig_status.update_layout(
            showlegend=False
        )

        st.plotly_chart(
            fig_status,
            width="stretch"
        )

    st.divider()

    # ==========================================
    # CLASSEMENT DES STATIONS
    # ==========================================

    st.header("Stations critiques")

    col1, col2 = st.columns(2)

    columns = [
        "station_name",
        "available_bikes",
        "available_docks",
        "occupancy_rate"
    ]

    operational = df[
        df["is_operational"] == True
    ]

    with col1:

        st.subheader("10 stations les moins disponibles")

        st.dataframe(
            operational.nsmallest(
                10,
                "available_bikes"
            )[columns],
            hide_index=True,
            width="stretch"
        )

    with col2:

        st.subheader("10 stations les plus saturées")

        st.dataframe(
            operational.nsmallest(
                10,
                "available_docks"
            )[columns],
            hide_index=True,
            width="stretch"
        )

    st.divider()

    # ==========================================
    # EVOLUTION TEMPORELLE
    # ==========================================

    st.header("Évolution temporelle par station")

    stations = (
        df[["station_id", "station_name"]]
        .drop_duplicates("station_id")
        .sort_values("station_name")
    )

    station_names = dict(
        zip(
            stations["station_id"],
            stations["station_name"]
        )
    )

    station_id = st.selectbox(
        "Sélectionner une station",
        options=list(station_names.keys()),
        format_func=lambda value: (
            station_names[value] or value
        )
    )

    metrics = load_station_metrics(station_id)

    if not metrics.empty:

        metrics["window_start"] = pd.to_datetime(
            metrics["window_start"],
            utc=True
        ).dt.tz_convert("Europe/Paris")

        fig_history = px.line(
            metrics,
            x="window_start",
            y=[
                "avg_available_bikes",
                "avg_available_docks"
            ],
            markers=True,
            labels={
                "window_start": "Heure",
                "value": "Disponibilité moyenne",
                "variable": "Indicateur"
            }
        )

        st.plotly_chart(
            fig_history,
            width="stretch"
        )

        fig_types = px.line(
            metrics,
            x="window_start",
            y=[
                "avg_mechanical_bikes",
                "avg_electric_bikes"
            ],
            markers=True,
            labels={
                "window_start": "Heure",
                "value": "Nombre moyen de vélos",
                "variable": "Type de vélo"
            }
        )

        st.plotly_chart(
            fig_types,
            width="stretch"
        )

        st.dataframe(
            metrics,
            hide_index=True,
            width="stretch"
        )

    else:
        st.info(
            "Aucune agrégation disponible pour cette station."
        )

    st.divider()

    st.caption(
        "Source : Vélib Métropole — API GBFS | "
        "Collecte toutes les 60 secondes | "
        "Agrégations sur 5 minutes | "
        "Actualisation toutes les 30 secondes"
    )


dashboard()
