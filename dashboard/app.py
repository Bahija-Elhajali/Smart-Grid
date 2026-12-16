import io
import json
import os
from pathlib import Path

import boto3
import pandas as pd
import plotly.express as px
import streamlit as st
from botocore.exceptions import BotoCoreError, ClientError

st.set_page_config(
    page_title="Smart Grid | Tableau de bord",
    page_icon="⚡",
    layout="wide",
)

st.title("⚡ Smart Grid Big Data")
st.caption("Suivi des prédictions et des anomalies de consommation électrique")

ENDPOINT = os.getenv("S3_ENDPOINT", "http://smartgrid-minio:9000")
BUCKET = os.getenv("S3_BUCKET", "smartgrid-final")
ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
PREDICTIONS_PREFIX = "ml/predictions/anomaly_detection/"

METRICS_FILE = Path(
    os.getenv(
        "ML_METRICS_PATH",
        "/app/spark-mllib/results/metrics.json"
    )
)

@st.cache_data(ttl=60, show_spinner=False)
def load_metrics(path_string: str, modified_time: float):
    path = Path(path_string)
    if not path.exists():
        return None
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


@st.cache_data(ttl=60, show_spinner=False)
def load_predictions(endpoint, bucket, access_key, secret_key, prefix):
    if not access_key or not secret_key:
        raise RuntimeError("Les identifiants MinIO ne sont pas définis dans .env.")

    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
    )

    paginator = client.get_paginator("list_objects_v2")
    frames = []
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item["Key"]
            if key.endswith(".parquet"):
                response = client.get_object(Bucket=bucket, Key=key)
                frames.append(pd.read_parquet(io.BytesIO(response["Body"].read())))
                keys.append(key)

    if not frames:
        return pd.DataFrame(), keys
    return pd.concat(frames, ignore_index=True), keys


st.subheader("Indicateurs du modèle MLlib")
metrics = None
if METRICS_FILE.exists():
    metrics = load_metrics(str(METRICS_FILE), METRICS_FILE.stat().st_mtime)

if metrics:
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Accuracy", f"{metrics.get('accuracy', 0):.1%}")
    m2.metric("Précision", f"{metrics.get('precision', 0):.1%}")
    m3.metric("Recall", f"{metrics.get('recall', 0):.1%}")
    m4.metric("F1-score", f"{metrics.get('f1_score', 0):.1%}")
    with st.expander("Détails de l'évaluation du modèle"):
        st.json(metrics)
else:
    st.info(
        "Les métriques ne sont pas encore disponibles. "
        "Elles apparaîtront après l'exécution réussie de la tâche "
        "entrainer_random_forest dans Airflow."
    )

st.divider()
st.subheader("Mesures et anomalies détectées")

try:
    predictions, object_keys = load_predictions(
        ENDPOINT, BUCKET, ACCESS_KEY, SECRET_KEY, PREDICTIONS_PREFIX
    )
    if predictions.empty:
        st.warning(
            "Aucun fichier de prédictions trouvé dans MinIO. "
            "Lance d'abord le pipeline Airflow jusqu'à la tâche de prédiction."
        )
    else:
        total = len(predictions)
        if "anomaly_status" in predictions.columns:
            anomalies = int((predictions["anomaly_status"] == "ANOMALY").sum())
        elif "predicted_anomaly" in predictions.columns:
            anomalies = int((predictions["predicted_anomaly"] == 1).sum())
        else:
            anomalies = 0
        normales = total - anomalies

        c1, c2, c3 = st.columns(3)
        c1.metric("Mesures analysées", f"{total:,}".replace(",", " "))
        c2.metric("Anomalies détectées", f"{anomalies:,}".replace(",", " "))
        c3.metric("Mesures normales", f"{normales:,}".replace(",", " "))

        if "anomaly_status" in predictions.columns:
            counts = (
                predictions["anomaly_status"]
                .fillna("INCONNU")
                .value_counts()
                .rename_axis("Statut")
                .reset_index(name="Nombre")
            )
            st.plotly_chart(
                px.pie(counts, names="Statut", values="Nombre", title="Répartition des mesures"),
                use_container_width=True,
            )

        if "quartier" in predictions.columns and "anomaly_status" in predictions.columns:
            by_area = (
                predictions.groupby(["quartier", "anomaly_status"])
                .size()
                .reset_index(name="Nombre")
            )
            st.plotly_chart(
                px.bar(
                    by_area,
                    x="quartier",
                    y="Nombre",
                    color="anomaly_status",
                    barmode="group",
                    title="Mesures normales et anomalies par quartier",
                ),
                use_container_width=True,
            )

        if "active_power" in predictions.columns:
            st.plotly_chart(
                px.histogram(
                    predictions,
                    x="active_power",
                    color="anomaly_status" if "anomaly_status" in predictions.columns else None,
                    title="Distribution de la puissance active",
                    nbins=30,
                ),
                use_container_width=True,
            )

        st.markdown("**Aperçu des prédictions**")
        preferred = [
            c for c in [
                "meter_id", "quartier", "event_time", "timestamp",
                "active_power", "voltage", "intensity",
                "anomaly_probability", "predicted_anomaly", "anomaly_status",
            ] if c in predictions.columns
        ]
        st.dataframe(
            predictions[preferred] if preferred else predictions,
            use_container_width=True,
            hide_index=True,
        )
        st.caption(f"Fichiers Parquet lus depuis MinIO : {len(object_keys)}")

except (BotoCoreError, ClientError, RuntimeError, OSError, ValueError) as exc:
    st.error(f"Impossible de lire les prédictions depuis MinIO : {exc}")

st.caption("Actualisation automatique des données en cache toutes les 60 secondes.")
