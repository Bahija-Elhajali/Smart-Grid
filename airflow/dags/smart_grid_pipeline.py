
import os
import shlex

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


# ============================================================
# 1. CONFIGURATION
# ============================================================

SPARK_CONTAINER = os.getenv(
    "SPARK_CONTAINER", "jupyter"
)

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"

PROJECT_DIR = os.getenv(
    "SPARK_PROJECT_DIR",
    "/tmp/smartgrid-final"
)

MAVEN_REPOSITORY = (
    "https://repo.maven.apache.org/maven2"
)

HUDI_PACKAGES = (
    "org.apache.hudi:"
    "hudi-spark3.5-bundle_2.12:1.0.2,"
    "org.apache.hadoop:"
    "hadoop-aws:3.3.4"
)

KAFKA_PACKAGES = (
    "org.apache.spark:"
    "spark-sql-kafka-0-10_2.12:3.5.1,"
    "org.apache.hadoop:"
    "hadoop-aws:3.3.4"
)


# ============================================================
# 2. GENERATION DES COMMANDES SPARK
# ============================================================

def spark_task(
    script_path,
    packages=HUDI_PACKAGES,
    extra_env=None
):

    command = [
        "docker",
        "exec",
        "-e", "MINIO_ROOT_USER",
        "-e", "MINIO_ROOT_PASSWORD",
        "-e", "S3_ENDPOINT",
        "-e", "S3_BUCKET",
        "-e", "KAFKA_SERVER",
        "-e", "KAFKA_TOPIC"
    ]

    for key, value in (extra_env or {}).items():

        command.extend([
            "-e",
            f"{key}={value}"
        ])

    command.extend([
        SPARK_CONTAINER,
        SPARK_SUBMIT,
        "--master", os.getenv("SPARK_MASTER_URL", "spark://smartgrid-spark-master:7077"),
        "--deploy-mode", "client",
        "--driver-memory", "1g",
        "--executor-memory", "1g",
        "--executor-cores", "2",
        "--total-executor-cores", "4",
        "--conf", "spark.driver.host=" + SPARK_CONTAINER,
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.sql.shuffle.partitions=8",
        "--repositories", MAVEN_REPOSITORY,
        "--packages", packages,
        f"{PROJECT_DIR}/{script_path}"
    ])

    return (
        "set -euo pipefail\n"
        ': "${MINIO_ROOT_USER:?Identifiant absent}"\n'
        ': "${MINIO_ROOT_PASSWORD:?Mot de passe absent}"\n'
        ': "${S3_ENDPOINT:?Endpoint absent}"\n'
        ': "${S3_BUCKET:?Bucket absent}"\n'
        ': "${KAFKA_SERVER:?Serveur Kafka absent}"\n'
        ': "${KAFKA_TOPIC:?Topic Kafka absent}"\n'
        + shlex.join(command)
    )


# ============================================================
# 3. CONFIGURATION AIRFLOW
# ============================================================

default_args = {
    "owner": "smart-grid-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30)
}


# ============================================================
# 4. DEFINITION DU DAG
# ============================================================

with DAG(
    dag_id="smart_grid_pipeline",
    description=(
        "Orchestration du pipeline Smart Grid "
        "Big Data et Machine Learning"
    ),
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=[
        "SmartGrid",
        "BigData",
        "Kafka",
        "Spark",
        "Hudi",
        "MLlib"
    ]
) as dag:

    # --------------------------------------------------------
    # TACHE 1 : VERIFICATION DE L'ENVIRONNEMENT
    # --------------------------------------------------------

    check_spark = BashOperator(
        task_id="verifier_spark_et_docker",
        bash_command=(
            "set -euo pipefail\n"
            f"docker exec {SPARK_CONTAINER} "
            f"{SPARK_SUBMIT} --version\n"
            f"docker exec {SPARK_CONTAINER} "
            f"test -d {PROJECT_DIR}/data-lake\n"
            f"docker exec {SPARK_CONTAINER} "
            f"test -d {PROJECT_DIR}/Spark\n"
            f"docker exec {SPARK_CONTAINER} "
            f"test -d {PROJECT_DIR}/spark-mllib\n"
            "echo ENVIRONMENT_CHECK_OK"
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 2 : KAFKA VERS BRONZE
    # --------------------------------------------------------

    bronze = BashOperator(
        task_id="kafka_vers_bronze",
        bash_command=spark_task(
            "data-lake/bronze/kafka_to_bronze.py",
            packages=KAFKA_PACKAGES
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 3 : BRONZE VERS SILVER HUDI
    # --------------------------------------------------------

    silver = BashOperator(
        task_id="bronze_vers_silver_hudi",
        bash_command=spark_task(
            "data-lake/silver/bronze_to_silver_v2.py",
            extra_env={
                "DRY_RUN": "false",
                "ALLOW_SILVER_WRITE": "true",
                "ALLOW_QUARANTINE_WRITE": "true"
            }
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 4 : SILVER VERS GOLD HUDI
    # --------------------------------------------------------

    gold = BashOperator(
        task_id="silver_vers_gold_hudi",
        bash_command=spark_task(
            "data-lake/gold/silver_to_gold_v2.py",
            extra_env={
                "DRY_RUN": "false",
                "ALLOW_GOLD_WRITE": "true"
            }
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 5 : INDICATEURS SPARK ANALYTICS
    # --------------------------------------------------------

    gold_analytics = BashOperator(
        task_id="calculer_indicateurs_gold_spark",
        bash_command=spark_task(
            "Spark/spark/gold_indicators.py",
            extra_env={
                "ALLOW_SPARK_GOLD_WRITE": "true"
            }
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 6 : ENTRAINEMENT RANDOM FOREST
    # --------------------------------------------------------

    train_model = BashOperator(
        task_id="entrainer_random_forest",
        bash_command=spark_task(
            "spark-mllib/train_evaluate.py"
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 7 : PREDICTION DES ANOMALIES
    # --------------------------------------------------------

    predict = BashOperator(
        task_id="detecter_anomalies_et_sauvegarder",
        bash_command=spark_task(
            "spark-mllib/predict.py",
            extra_env={
                "ALLOW_ML_PREDICTIONS_WRITE": "true"
            }
        ),
        do_xcom_push=False
    )

    # --------------------------------------------------------
    # TACHE 8 : PUBLICATION DES METRIQUES ML
    # --------------------------------------------------------

    publish_metrics = BashOperator(
        task_id="publier_metriques_dashboard",
        bash_command=(
            "set -euo pipefail\n"
            "mkdir -p /opt/airflow/metrics\n"
            f"docker cp {SPARK_CONTAINER}:"
            f"{PROJECT_DIR}/spark-mllib/results/metrics.json "
            "/opt/airflow/metrics/metrics.json.tmp\n"
            "python -m json.tool "
            "/opt/airflow/metrics/metrics.json.tmp "
            "> /dev/null\n"
            "mv /opt/airflow/metrics/metrics.json.tmp "
            "/opt/airflow/metrics/metrics.json\n"
            "echo DASHBOARD_METRICS_PUBLISHED"
        ),
        do_xcom_push=False
    )

    # ========================================================
    # 5. DEPENDANCES ENTRE LES TACHES
    # ========================================================

    check_spark >> bronze >> silver

    silver >> [gold, gold_analytics]

    [gold, gold_analytics] >> train_model

    train_model >> predict >> publish_metrics
