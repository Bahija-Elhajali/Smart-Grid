# Smart Grid - Airflow Orchestration

## Responsable

Khadija ANEJJAR - Master IISE

## Objectif

Automatiser et superviser les traitements du pipeline Big Data,
depuis Kafka jusqu'aux predictions et au dashboard.

## Technologies

- Apache Airflow 2.10.5
- PostgreSQL 16
- LocalExecutor
- Apache Spark 3.5.1
- Docker Compose
- Python 3.11

## Architecture

Airflow Webserver : interface de supervision.
Airflow Scheduler : planification et execution des taches.
PostgreSQL : stockage des metadonnees Airflow.
Spark Runner : soumission des traitements au cluster Spark.

## Fichiers

- Dockerfile : environnement Airflow avec client Docker.
- dags/smart_grid_pipeline.py : orchestration du pipeline.

## Configuration du DAG

| Parametre | Valeur |
|---|---|
| DAG ID | smart_grid_pipeline |
| Declenchement | Manuel |
| Catchup | False |
| Max active runs | 1 |
| Max active tasks | 1 |
| Retries | 1 |
| Retry delay | 2 minutes |
| Timeout par tache | 30 minutes |

## Pipeline

| Ordre | Tache | Statut final |
|---:|---|---|
| 1 | verifier_spark_et_docker | SUCCESS |
| 2 | kafka_vers_bronze | SUCCESS |
| 3 | bronze_vers_silver_hudi | SUCCESS |
| 4 | silver_vers_gold_hudi | SUCCESS |
| 5 | calculer_indicateurs_gold_spark | SUCCESS |
| 6 | entrainer_random_forest | SUCCESS |
| 7 | detecter_anomalies_et_sauvegarder | SUCCESS |
| 8 | publier_metriques_dashboard | SUCCESS |

Les traitements Gold Hudi et Gold Analytics dependent
de Silver. Ils doivent etre termines avant l'entrainement.

## Execution distribuee

Les traitements Spark sont soumis au Master depuis
le conteneur Spark Runner.

Le cluster utilise deux Workers, quatre cores et
deux Go de memoire totale pour les executors.

## Interface

    http://localhost:8084

## Validation finale

- 8 taches sur 8 executees avec succes.
- PostgreSQL operationnel.
- LocalExecutor operationnel.
- Cluster Spark distribue operationnel.
- Publication des metriques ML validee.

Identifiant du run final :

    manual__2026-12-16T23:15:52+00:00

Preuve conservee dans :

    docs/validation/airflow_final_run.json

Le run final a ete repris apres une interruption
liee a un manque d'espace disque.

Les huit taches ont finalement obtenu le statut SUCCESS.

Un run distribue anterieur avait egalement valide
les huit taches sans cette interruption.

## Securite

Les identifiants sont configures dans le fichier .env.

Le fichier .env est exclu du repository Git.

Le montage du socket Docker est reserve a cet
environnement local de demonstration.

## Perspectives

- Planification automatique des traitements.
- Notifications en cas d'echec.
- Supervision avancee des ressources.
- Renforcement de la securite pour la production.
