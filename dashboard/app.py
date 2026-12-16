
import io
import json
import os
from pathlib import Path

import boto3
import pandas as pd
import plotly.express as px
import streamlit as st

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError


# ============================================================
# 1. CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="Smart Grid | Intelligent Energy Monitoring",
    layout="wide",
)

st.title("Smart Grid — Intelligent Energy Monitoring")

st.caption(
    "Big Data Analytics & Machine Learning "
    "for Smart Energy Management"
)

ENDPOINT = os.getenv(
    "S3_ENDPOINT",
    "http://smartgrid-minio:9000"
)

BUCKET = os.getenv(
    "S3_BUCKET",
    "smartgrid-final"
)

ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

PREDICTIONS_PREFIX = (
    "ml/predictions/anomaly_detection/"
)

GOLD_PREFIX = "gold/spark_indicators_v2/"

METRICS_FILE = Path(
    os.getenv(
        "ML_METRICS_PATH",
        "/app/spark-mllib/results/metrics.json"
    )
)


# ============================================================
# 2. LECTURE DES DONNEES
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def load_metrics(path_string, modified_time):

    path = Path(path_string)

    if not path.exists():
        return None

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


@st.cache_data(ttl=60, show_spinner=False)
def load_parquet(
    endpoint,
    bucket,
    access_key,
    secret_key,
    prefix
):

    if not access_key or not secret_key:
        raise RuntimeError(
            "Les identifiants SILO ne sont pas définis."
        )

    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            connect_timeout=5,
            read_timeout=30,
            retries={"max_attempts": 2}
        )
    )

    paginator = client.get_paginator(
        "list_objects_v2"
    )

    frames = []
    keys = []

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix
    ):

        for item in page.get("Contents", []):

            key = item["Key"]

            if key.endswith(".parquet"):

                response = client.get_object(
                    Bucket=bucket,
                    Key=key
                )

                body = response["Body"]

                try:

                    frames.append(
                        pd.read_parquet(
                            io.BytesIO(body.read())
                        )
                    )

                    keys.append(key)

                finally:

                    body.close()

    if not frames:
        return pd.DataFrame(), keys

    return pd.concat(
        frames,
        ignore_index=True
    ), keys


def read_dataset(prefix):

    return load_parquet(
        ENDPOINT,
        BUCKET,
        ACCESS_KEY,
        SECRET_KEY,
        prefix
    )


def display_chart(fig):

    st.plotly_chart(
        fig,
        width="stretch"
    )


def percentage(metrics, key):

    value = metrics.get(key)

    if value is None:
        return "N/A"

    return f"{value:.1%}"


# ============================================================
# 3. SIDEBAR
# ============================================================

st.sidebar.header("Configuration")

st.sidebar.caption("Source des données")

st.sidebar.code(BUCKET)

auto_refresh = st.sidebar.checkbox(
    "Actualisation automatique (60 s)",
    value=True
)

if st.sidebar.button(
    "Actualiser les données",
    width="stretch"
):

    st.cache_data.clear()
    st.rerun()

st.sidebar.divider()

st.sidebar.caption(
    "MQTT / Kafka / Spark / Hudi / MLlib"
)


# ============================================================
# 4. DASHBOARD
# ============================================================

@st.fragment(
    run_every="60s" if auto_refresh else None
)
def render_dashboard():

    # ========================================================
    # 4.1 INDICATEURS DU MODELE MLLIB
    # ========================================================

    st.subheader("Indicateurs du modèle MLlib")

    metrics = None

    try:

        if METRICS_FILE.exists():

            metrics = load_metrics(
                str(METRICS_FILE),
                METRICS_FILE.stat().st_mtime
            )

    except (OSError, ValueError):

        st.warning(
            "Impossible de lire les métriques ML."
        )

    if metrics:

        m1, m2, m3, m4 = st.columns(4)

        m1.metric(
            "Accuracy",
            percentage(metrics, "accuracy")
        )

        m2.metric(
            "Précision",
            percentage(metrics, "precision")
        )

        m3.metric(
            "Recall",
            percentage(metrics, "recall")
        )

        m4.metric(
            "F1-score",
            percentage(metrics, "f1_score")
        )

        st.caption(
            "Évaluation sur le jeu de test chronologique. "
            "Les anomalies sont générées par simulation."
        )

        with st.expander(
            "Détails de l'évaluation du modèle"
        ):

            a1, a2, a3 = st.columns(3)

            a1.metric(
                "ROC-AUC",
                percentage(metrics, "roc_auc")
            )

            a2.metric(
                "PR-AUC",
                percentage(metrics, "pr_auc")
            )

            a3.metric(
                "Accuracy baseline",
                percentage(
                    metrics,
                    "baseline_accuracy"
                )
            )

            cm = metrics.get(
                "confusion_matrix", {}
            )

            if cm:

                matrix = [
                    [
                        cm["true_negatives"],
                        cm["false_positives"]
                    ],
                    [
                        cm["false_negatives"],
                        cm["true_positives"]
                    ]
                ]

                display_chart(
                    px.imshow(
                        matrix,
                        x=["Normal", "Anomalie"],
                        y=["Normal", "Anomalie"],
                        text_auto=True,
                        labels={
                            "x": "Classe prédite",
                            "y": "Classe réelle"
                        },
                        title=(
                            "Matrice de confusion "
                            "— Jeu de test"
                        ),
                        color_continuous_scale="Blues"
                    )
                )

            importance = pd.DataFrame([
                {
                    "Variable": name,
                    "Importance (%)": value * 100
                }
                for name, value in metrics.get(
                    "feature_importances", {}
                ).items()
            ])

            if not importance.empty:

                display_chart(
                    px.bar(
                        importance.sort_values(
                            "Importance (%)"
                        ),
                        x="Importance (%)",
                        y="Variable",
                        orientation="h",
                        title="Importance des variables"
                    )
                )

            t1, t2 = st.columns(2)

            t1.metric(
                "Mesures d'entraînement",
                metrics.get(
                    "training_rows", "N/A"
                )
            )

            t2.metric(
                "Mesures de test",
                metrics.get(
                    "testing_rows", "N/A"
                )
            )

            st.json(metrics)

    else:

        st.info(
            "Les métriques seront disponibles après "
            "l'entraînement du modèle Random Forest."
        )

    st.divider()

    # ========================================================
    # 4.2 CHARGEMENT DES PREDICTIONS
    # ========================================================

    try:

        predictions, object_keys = read_dataset(
            PREDICTIONS_PREFIX
        )

        if predictions.empty:

            st.warning(
                "Aucun fichier de prédictions "
                "trouvé dans SILO."
            )

            return

        required = [
            "record_key",
            "meter_id",
            "quartier",
            "event_time",
            "active_power",
            "voltage",
            "intensity",
            "is_anomaly",
            "predicted_anomaly",
            "anomaly_probability",
            "anomaly_status"
        ]

        missing = [
            column for column in required
            if column not in predictions.columns
        ]

        if missing:

            st.error(
                f"Colonnes manquantes : {missing}"
            )

            return

        predictions["event_time"] = pd.to_datetime(
            predictions["event_time"],
            errors="coerce",
            utc=True
        )

        predictions = predictions.sort_values(
            "event_time"
        )

        # ====================================================
        # 4.3 FILTRES INTERACTIFS
        # ====================================================

        st.subheader("Filtres de supervision")

        f1, f2, f3 = st.columns(3)

        quartiers = sorted(
            predictions["quartier"]
            .dropna()
            .unique()
        )

        selected_areas = f1.multiselect(
            "Quartiers",
            quartiers,
            default=quartiers
        )

        meters = sorted(
            predictions["meter_id"]
            .dropna()
            .unique()
        )

        selected_meters = f2.multiselect(
            "Compteurs",
            meters,
            default=meters
        )

        valid_dates = (
            predictions["event_time"].dropna()
        )

        if valid_dates.empty:

            st.error(
                "Aucune date valide disponible."
            )

            return

        min_date = valid_dates.min().date()
        max_date = valid_dates.max().date()

        period = f3.date_input(
            "Période",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date
        )

        if len(period) != 2:

            st.info(
                "Sélectionnez une période complète."
            )

            return

        start_date, end_date = period

        df = predictions[
            predictions["quartier"].isin(
                selected_areas
            )
            & predictions["meter_id"].isin(
                selected_meters
            )
            & (
                predictions["event_time"].dt.date
                >= start_date
            )
            & (
                predictions["event_time"].dt.date
                <= end_date
            )
        ].copy()

        if df.empty:

            st.warning(
                "Aucune mesure pour ces filtres."
            )

            return

        # ====================================================
        # 4.4 MESURES ET ANOMALIES
        # Design original conserve
        # ====================================================

        st.subheader(
            "Mesures et anomalies détectées"
        )

        total = len(df)

        anomalies = int(
            (df["predicted_anomaly"] == 1).sum()
        )

        normales = int(
            (df["predicted_anomaly"] == 0).sum()
        )

        c1, c2, c3 = st.columns(3)

        c1.metric(
            "Mesures analysées",
            f"{total:,}".replace(",", " ")
        )

        c2.metric(
            "Anomalies détectées",
            f"{anomalies:,}".replace(",", " ")
        )

        c3.metric(
            "Mesures normales",
            f"{normales:,}".replace(",", " ")
        )

        counts = (
            df["anomaly_status"]
            .fillna("INCONNU")
            .value_counts()
            .rename_axis("Statut")
            .reset_index(name="Nombre")
        )

        display_chart(
            px.pie(
                counts,
                names="Statut",
                values="Nombre",
                title="Répartition des mesures"
            )
        )

        by_area = (
            df.groupby([
                "quartier",
                "anomaly_status"
            ])
            .size()
            .reset_index(name="Nombre")
        )

        display_chart(
            px.bar(
                by_area,
                x="quartier",
                y="Nombre",
                color="anomaly_status",
                barmode="group",
                title=(
                    "Mesures normales et anomalies "
                    "par quartier"
                )
            )
        )

        display_chart(
            px.histogram(
                df,
                x="active_power",
                color="anomaly_status",
                title=(
                    "Distribution de la puissance active"
                ),
                labels={
                    "active_power": "Puissance active (kW)"
                },
                nbins=30
            )
        )

        # ====================================================
        # 4.5 ANALYSE ELECTRIQUE
        # ====================================================

        st.divider()

        st.subheader("Analyse électrique")

        e1, e2, e3, e4 = st.columns(4)

        e1.metric(
            "Puissance moyenne",
            f"{df['active_power'].mean():.3f} kW"
        )

        e2.metric(
            "Pic de puissance",
            f"{df['active_power'].max():.3f} kW"
        )

        e3.metric(
            "Tension moyenne",
            f"{df['voltage'].mean():.2f} V"
        )

        e4.metric(
            "Intensité moyenne",
            f"{df['intensity'].mean():.2f} A"
        )

        # ====================================================
        # 4.6 INDICATEURS GOLD SPARK
        # ====================================================

        st.subheader(
            "Indicateurs Gold — Spark Analytics"
        )

        st.caption(
            "Agrégats calculés par Spark à partir "
            "de Silver Hudi. Ces indicateurs globaux "
            "sont indépendants des filtres ci-dessus."
        )

        try:

            gold_areas, _ = read_dataset(
                GOLD_PREFIX
                + "consommation_quartier/"
            )

            gold_meters, _ = read_dataset(
                GOLD_PREFIX
                + "consommation_compteur/"
            )

            gold_time, _ = read_dataset(
                GOLD_PREFIX
                + "statistiques_temps/"
            )

            gold_anomalies, _ = read_dataset(
                GOLD_PREFIX
                + "anomalies/"
            )

            if not gold_areas.empty:

                display_chart(
                    px.bar(
                        gold_areas.sort_values(
                            "quartier"
                        ),
                        x="quartier",
                        y="puissance_moyenne_kw",
                        color="quartier",
                        title=(
                            "Puissance moyenne "
                            "par quartier — Gold"
                        ),
                        labels={
                            "puissance_moyenne_kw":
                                "Puissance moyenne (kW)"
                        }
                    )
                )

                with st.expander(
                    "Indicateurs détaillés par quartier"
                ):

                    st.dataframe(
                        gold_areas,
                        width="stretch",
                        hide_index=True
                    )

            if not gold_time.empty:

                gold_time["heure"] = pd.to_datetime(
                    gold_time["heure"],
                    errors="coerce"
                )

                gold_time = gold_time.sort_values(
                    "heure"
                )

                display_chart(
                    px.line(
                        gold_time,
                        x="heure",
                        y="puissance_moyenne_kw",
                        color="quartier",
                        title=(
                            "Évolution horaire "
                            "de la puissance — Gold"
                        ),
                        labels={
                            "heure": "Date et heure",
                            "puissance_moyenne_kw":
                                "Puissance moyenne (kW)"
                        }
                    )
                )

            if not gold_meters.empty:

                with st.expander(
                    "Indicateurs Gold par compteur"
                ):

                    st.dataframe(
                        gold_meters,
                        width="stretch",
                        hide_index=True
                    )

            if not gold_anomalies.empty:

                with st.expander(
                    "Anomalies simulées — Gold"
                ):

                    st.metric(
                        "Anomalies simulées",
                        len(gold_anomalies)
                    )

                    st.dataframe(
                        gold_anomalies,
                        width="stretch",
                        hide_index=True
                    )

            if gold_areas.empty and gold_time.empty:

                st.warning(
                    "Indicateurs Gold indisponibles."
                )

        except (
            BotoCoreError,
            ClientError,
            RuntimeError,
            OSError,
            ValueError,
            KeyError
        ) as exc:

            st.warning(
                f"Lecture Gold impossible : {exc}"
            )

        # ====================================================
        # 4.7 SUPERVISION DES COMPTEURS
        # ====================================================

        st.divider()

        st.subheader(
            "Supervision des compteurs intelligents"
        )

        meter = st.selectbox(
            "Sélectionner un compteur",
            sorted(df["meter_id"].unique())
        )

        meter_df = df[
            df["meter_id"] == meter
        ].sort_values("event_time")

        s1, s2, s3 = st.columns(3)

        s1.metric(
            "Compteur",
            meter
        )

        s2.metric(
            "Mesures",
            len(meter_df)
        )

        s3.metric(
            "Anomalies détectées",
            int(
                meter_df["predicted_anomaly"].sum()
            )
        )

        display_chart(
            px.line(
                meter_df,
                x="event_time",
                y="active_power",
                title=f"Historique de puissance — {meter}",
                labels={
                    "event_time": "Date et heure",
                    "active_power": "Puissance (kW)"
                }
            )
        )

        display_chart(
            px.scatter(
                meter_df,
                x="event_time",
                y="active_power",
                color="anomaly_status",
                title="Localisation temporelle des anomalies",
                labels={
                    "event_time": "Date et heure",
                    "active_power": "Puissance (kW)"
                }
            )
        )

        # ====================================================
        # 4.8 ALERTES ET EXPORT
        # ====================================================

        st.divider()

        st.subheader("Alertes et anomalies")

        simulated = int(
            df["is_anomaly"].sum()
        )

        a1, a2, a3 = st.columns(3)

        a1.metric(
            "Anomalies simulées",
            simulated
        )

        a2.metric(
            "Anomalies prédites",
            anomalies
        )

        a3.metric(
            "Taux d'anomalies prédites",
            f"{anomalies / total:.2%}"
        )

        threshold = st.slider(
            "Probabilité minimale à afficher",
            min_value=0.0,
            max_value=1.0,
            value=0.5,
            step=0.05
        )

        st.caption(
            "Ce seuil filtre les alertes affichées "
            "sans modifier les décisions du modèle."
        )

        alerts = df[
            (df["predicted_anomaly"] == 1)
            & (
                df["anomaly_probability"]
                >= threshold
            )
        ].sort_values(
            "anomaly_probability",
            ascending=False
        )

        preferred = [
            column for column in [
                "meter_id",
                "quartier",
                "event_time",
                "active_power",
                "voltage",
                "intensity",
                "anomaly_probability",
                "predicted_anomaly",
                "anomaly_status"
            ]
            if column in df.columns
        ]

        st.dataframe(
            alerts[preferred],
            width="stretch",
            hide_index=True
        )

        st.download_button(
            "Exporter les anomalies (CSV)",
            data=alerts[preferred].to_csv(
                index=False
            ),
            file_name="smartgrid_anomalies.csv",
            mime="text/csv"
        )

        # ====================================================
        # 4.9 TABLEAU ORIGINAL DES PREDICTIONS
        # ====================================================

        st.divider()

        st.markdown(
            "**Aperçu des prédictions**"
        )

        st.dataframe(
            df[preferred],
            width="stretch",
            hide_index=True
        )

        st.download_button(
            "Exporter les prédictions (CSV)",
            data=df[preferred].to_csv(
                index=False
            ),
            file_name="smartgrid_predictions.csv",
            mime="text/csv"
        )

        st.caption(
            f"Fichiers Parquet lus depuis SILO : "
            f"{len(object_keys)}"
        )

        # ====================================================
        # 4.10 QUALITE DES DONNEES
        # ====================================================

        with st.expander(
            "Qualité des données et traçabilité"
        ):

            unique_keys = predictions[
                "record_key"
            ].nunique()

            duplicate_keys = int(
                predictions["record_key"]
                .duplicated()
                .sum()
            )

            q1, q2, q3 = st.columns(3)

            q1.metric(
                "Prédictions stockées",
                len(predictions)
            )

            q2.metric(
                "Clés uniques",
                unique_keys
            )

            q3.metric(
                "Doublons",
                duplicate_keys
            )

            if duplicate_keys == 0:

                st.success(
                    "Aucune clé dupliquée détectée."
                )

            else:

                st.warning(
                    "Des clés dupliquées sont présentes."
                )

            st.code(
                f"s3://{BUCKET}/{PREDICTIONS_PREFIX}"
            )

    except (
        BotoCoreError,
        ClientError,
        RuntimeError,
        OSError,
        ValueError,
        KeyError
    ) as exc:

        st.error(
            f"Impossible de charger les données : {exc}"
        )

    st.caption(
        "Actualisation automatique toutes les 60 secondes."
        if auto_refresh
        else "Actualisation automatique désactivée."
    )


render_dashboard()

st.divider()

st.caption(
    "Smart Grid | Master IISE | "
    "Big Data & Intelligent Systems"
)
