# Smart Grid — Data Lake & Apache Hudi

## 1. Présentation

Le module Data Lake assure l'ingestion, le stockage, la validation, la transformation et l'agrégation des données de consommation électrique.

Il repose sur une architecture Medallion composée de trois couches : Bronze, Silver et Gold, complétées par une couche Quarantine destinée aux données conflictuelles ou invalides.

**Responsable du module : Noura ABAKRI**

Master IISE — Faculté des Sciences d'Agadir — Université Ibn Zohr.

## 2. Technologies

| Technologie | Version / Type |
|---|---|
| Apache Spark | 3.5.1 |
| Apache Hudi | 1.0.2 |
| Apache Kafka | 3.8.0 |
| Hadoop AWS | 3.3.4 |
| Stockage | SILO — S3 compatible |
| Apache Airflow | 2.10.5 |
| Langage | Python / PySpark / Spark SQL |
| Déploiement | Docker Compose |
| Format analytique | Parquet |
| Tables transactionnelles | Hudi COPY_ON_WRITE |

## 3. Architecture

```text
MQTT Simulator
      |
      v
Apache Kafka
      |
      v
Bronze — Raw JSON
      |
      v
Spark Distributed Processing
      |
      +----> Quarantine Hudi
      |
      v
Silver — Hudi V2
      |
      +----> Spark MLlib
      |
      v
Gold — Hudi V2 / Parquet
      |
      v
Streamlit Dashboard
```

Le traitement est orchestré par Apache Airflow et exécuté sur un cluster Spark Standalone composé d'un Master et de deux Workers.

## 4. Organisation du stockage

Bucket final : `smartgrid-final`

| Couche | Chemin |
|---|---|
| Bronze | `bronze/releves/` |
| Checkpoints | `checkpoints/bronze_kafka/` |
| Silver | `silver/mesures_hudi_v2` |
| Gold Hudi | `gold/consommation_quartier_v2` |
| Gold Analytics | `gold/spark_indicators_v2/` |
| Quarantine | `quarantine/silver_conflicts_v2` |
| Modèle ML | `models/smartgrid_anomaly_random_forest` |
| Prédictions ML | `ml/predictions/anomaly_detection` |

Les tables historiques du bucket `smartgrid-lake` sont conservées séparément du pipeline final.

## 5. Couche Bronze

Script principal : `bronze/kafka_to_bronze.py`

La couche Bronze utilise Spark Structured Streaming pour consommer les messages du topic Kafka `releves-final`.

Les messages sont stockés au format JSON sans transformation métier.

Métadonnées conservées :

- raw_json
- topic
- partition
- offset
- kafka_timestamp

Les checkpoints Spark permettent de conserver la progression de la consommation Kafka.

Le mode AvailableNow permet de traiter les messages disponibles puis de terminer le traitement.

## 6. Couche Silver V2

Script principal : `silver/bronze_to_silver_v2.py`

Fonctionnalités :

- Parsing des messages JSON.
- Normalisation des dates.
- Validation des champs obligatoires.
- Contrôle des valeurs électriques.
- Génération d'une clé métier par compteur et horodatage.
- Déduplication des mesures.
- Gestion des révisions.
- Détection des conflits.
- Écriture transactionnelle Apache Hudi.

Configuration Hudi :

| Paramètre | Valeur |
|---|---|
| Table | mesures_silver |
| Type | COPY_ON_WRITE |
| Opération | UPSERT |
| Record key | record_key |
| Precombine field | revision |
| Record merge mode | EVENT_TIME_ORDERING |

Une révision supérieure représente une correction plus récente d'une mesure.

Les mesures partageant une même clé et une même révision, mais présentant des valeurs différentes, sont considérées comme conflictuelles.

## 7. Couche Quarantine

La couche Quarantine permet d'isoler les enregistrements rejetés afin de préserver la qualité de Silver.

Les métadonnées de quarantaine comprennent notamment :

- quarantine_key
- reason
- quarantined_at
- quarantine_version

L'écriture nécessite une autorisation explicite.

La détection des conflits intra-batch est implémentée. Les scénarios de conflits entre plusieurs exécutions et l'idempotence complète de la quarantaine nécessitent des tests complémentaires.

## 8. Couche Gold V2

Script principal : `gold/silver_to_gold_v2.py`

Les mesures Silver sont agrégées par quartier et par date.

Indicateurs calculés :

- Nombre de mesures.
- Nombre de compteurs.
- Puissance moyenne.
- Puissance maximale.
- Puissance minimale.
- Tension moyenne.
- Intensité moyenne.
- Nombre d'anomalies.
- Taux d'anomalies.

Les résultats sont enregistrés dans une table Hudi COPY_ON_WRITE avec une opération UPSERT.

Des indicateurs analytiques complémentaires sont produits au format Parquet par le module Spark Analytics.

## 9. Protection des écritures

Les traitements Silver et Gold utilisent des mécanismes de protection contre les écritures accidentelles.

| Variable | Fonction |
|---|---|
| DRY_RUN | Simulation sans écriture |
| ALLOW_SILVER_WRITE | Autorisation d'écriture Silver |
| ALLOW_GOLD_WRITE | Autorisation d'écriture Gold |
| ALLOW_QUARANTINE_WRITE | Autorisation d'écriture Quarantine |
| ALLOW_SPARK_GOLD_WRITE | Autorisation d'écriture Gold Analytics |

Le DAG Airflow configure explicitement les autorisations nécessaires aux traitements du pipeline final.

## 10. Résultats de validation

| Indicateur | Résultat |
|---|---:|
| Messages Bronze | 5 001 |
| Doublons Bronze | 1 |
| Mesures Silver uniques | 5 000 |
| Compteurs | 20 |
| Quartiers | 4 |
| Mesures par quartier | 1 250 |
| Mesures normales | 4 789 |
| Anomalies | 211 |
| Taux d'anomalies | 4,22 % |
| Agrégations Gold Hudi | 24 |
| Puissance moyenne globale | 1,979 kW |
| Puissance maximale | 33,984 kW |
| Tension moyenne | 241,11 V |
| Intensité moyenne | 7,09 A |

La cohérence des volumes de données entre Silver et Gold a été vérifiée.

## 11. Validation du versioning Hudi

Un test expérimental sur une table isolée a confirmé le comportement suivant :

```text
Revision 1 : puissance = 2.45 kW
Revision 2 : puissance = 2.90 kW
Revision 1 : puissance = 2.45 kW

Resultat final :
Revision 2 : puissance = 2.90 kW
```

Ce test démontre la conservation de la révision supérieure dans les conditions expérimentales testées.

Des tests préliminaires ont également validé la détection et la persistance de deux variantes conflictuelles dans une table Quarantine.

Ces tests isolés sont distincts de la validation finale sur 5 000 mesures.

## 12. Orchestration et exécution

Depuis la racine du repository :

```bash
docker compose up -d
docker compose ps
```

Interface Airflow :

http://localhost:8084

DAG : `smart_grid_pipeline`

Les tâches Data Lake sont intégrées dans le pipeline automatisé.

Le run final du 16 décembre 2026 a obtenu huit tâches sur huit en état success après reprise d'une interruption de l'environnement Docker.

Les preuves de validation sont disponibles dans :

- `../docs/validation/airflow_final_run.json`
- `../docs/validation/ml_metrics_final.json`

## 13. Sécurité

Les identifiants du stockage S3 sont fournis par les variables d'environnement :

- MINIO_ROOT_USER
- MINIO_ROOT_PASSWORD
- S3_ENDPOINT
- S3_BUCKET

Le fichier `.env` reste strictement local.

Les données brutes, les résultats générés, les dépendances téléchargées et les volumes Docker ne sont pas publiés dans GitHub.

## 14. Limites et perspectives

- Les anomalies du dataset final sont générées artificiellement.
- Le cluster distribué est déployé sur une seule machine physique.
- Les tests de conflits inter-batch et d'idempotence Quarantine restent à approfondir.
- Une validation sur un réseau électrique réel constitue une perspective future.
- Un déploiement sur plusieurs machines physiques permettrait d'étudier la scalabilité réelle.

## 15. Collaboration

Le module Data Lake est intégré aux modules Ingestion, Spark Analytics, Spark MLlib, Airflow et Dashboard.

L'intégration finale est réalisée sur la branche `integration/final`, en conservant l'historique des contributions individuelles.
