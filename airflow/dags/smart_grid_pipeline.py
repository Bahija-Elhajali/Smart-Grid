from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_CONTAINER = "smartgrid-spark-master"
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"

# Les variables MINIO_ROOT_USER et MINIO_ROOT_PASSWORD sont fournies
# au conteneur Airflow par le fichier .env du projet.
SPARK_COMMON = r"""
set -euo pipefail
: "${{MINIO_ROOT_USER:?MINIO_ROOT_USER absent du fichier .env}}"
: "${{MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD absent du fichier .env}}"
docker exec -e PYTHONPATH=/opt/spark {extra_env} {container} {submit} \
  --master 'local[2]' \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.access.key="$MINIO_ROOT_USER" \
  --conf spark.hadoop.fs.s3a.secret.key="$MINIO_ROOT_PASSWORD" \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  {script}
"""


def spark_task(script_path, extra_env=""):
    return SPARK_COMMON.format(
        extra_env=extra_env,
        container=SPARK_CONTAINER,
        submit=SPARK_SUBMIT,
        script=script_path,
    )


default_args = {
    "owner": "smart-grid-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="smart_grid_pipeline",
    description="Orchestration Airflow du pipeline Smart Grid Big Data",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["SmartGrid", "BigData", "Airflow"],
) as dag:

    check_spark = BashOperator(
        task_id="verifier_spark_et_docker",
        bash_command=(
            "set -euo pipefail; "
            "docker exec smartgrid-spark-master "
            "/opt/spark/bin/spark-submit --version"
        ),
    )

    bronze = BashOperator(
        task_id="kafka_vers_bronze",
        bash_command=spark_task(
            "/opt/spark/data-lake/bronze/kafka_to_bronze.py"
        ),
    )

    silver = BashOperator(
        task_id="bronze_vers_silver_hudi",
        bash_command=spark_task(
            "/opt/spark/data-lake/silver/bronze_to_silver_v2.py",
            "-e DRY_RUN=false -e ALLOW_SILVER_WRITE=true "
            "-e ALLOW_QUARANTINE_WRITE=true",
        ),
    )

    gold = BashOperator(
        task_id="silver_vers_gold_hudi",
        bash_command=spark_task(
            "/opt/spark/data-lake/gold/silver_to_gold_v2.py",
            "-e DRY_RUN=false",
        ),
    )

    train_model = BashOperator(
        task_id="entrainer_random_forest",
        bash_command=spark_task(
            "/opt/spark/spark-mllib/train_evaluate.py"
        ),
    )

    predict = BashOperator(
        task_id="detecter_anomalies_et_sauvegarder",
        bash_command=spark_task(
            "/opt/spark/spark-mllib/predict.py"
        ),
    )

    check_spark >> bronze >> silver >> gold >> train_model >> predict
