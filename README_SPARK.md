# Smart Grid - Distributed Spark Analytics

## Responsable

Salma BOUMART - Master IISE

## Objectif

Analyser les mesures electriques avec Apache Spark,
DataFrames, Spark SQL et Structured Streaming.

## Technologies

- Apache Spark 3.5.1
- PySpark
- Spark SQL
- Spark Structured Streaming
- Apache Hudi 1.0.2
- Apache Kafka
- Parquet
- Docker Compose

## Architecture distribuee

| Composant | Configuration |
|---|---|
| Spark Master | 1 |
| Spark Workers | 2 |
| Cores par Worker | 2 |
| Memoire par Worker | 1 Go |
| Total cores | 4 |
| Memoire totale Workers | 2 Go |
| Master URL | spark://smartgrid-spark-master:7077 |

## Scripts

| Script | Fonction |
|---|---|
| spark_sql.py | Analyse Gold Hudi |
| spark/dataframes_analysis.py | Analyse Silver |
| spark/spark_sql_analysis.py | Requetes SQL |
| spark/streaming_consumer.py | Analyse Kafka Streaming |
| spark/gold_indicators.py | Indicateurs Parquet |
| test_distributed.py | Validation distribuee |
| Dockerfile | Environnement Spark portable |

## Sources de donnees

- Bucket : smartgrid-final
- Kafka : releves-final
- Silver : silver/mesures_hudi_v2
- Gold : gold/consommation_quartier_v2

## Analyses

- Consommation par quartier.
- Consommation par compteur.
- Statistiques temporelles.
- Detection des mesures anormales.
- Statistiques electriques.
- Agregations et moyennes ponderees.

## Structured Streaming

Le script streaming_consumer.py permet de lire Kafka
en mode test ou continu.

Le stockage persistant Bronze est assure par le Data Lake.

## Gold Analytics

Destination :

    s3a://smartgrid-final/gold/spark_indicators_v2/

| Dataset Parquet | Lignes |
|---|---:|
| consommation_quartier | 4 |
| consommation_compteur | 20 |
| statistiques_temps | 500 |
| anomalies | 211 |

## Resultats valides

| Indicateur | Valeur |
|---|---:|
| Mesures | 5000 |
| Compteurs | 20 |
| Quartiers | 4 |
| Mesures normales | 4789 |
| Anomalies | 211 |
| Taux anomalies | 4.22 % |
| Puissance moyenne | 1.979 kW |
| Puissance minimale | 0.177 kW |
| Puissance maximale | 33.984 kW |
| Tension moyenne | 241.11 V |
| Intensite moyenne | 7.09 A |

## Resultats par quartier

| Quartier | Mesures | Puissance moyenne | Anomalies |
|---|---:|---:|---:|
| Q1 | 1250 | 1.927 kW | 50 |
| Q2 | 1250 | 2.038 kW | 57 |
| Q3 | 1250 | 1.915 kW | 47 |
| Q4 | 1250 | 2.037 kW | 57 |

## Validation distribuee

- Deux Workers actifs.
- Execution sur deux conteneurs distincts.
- Traitement de 1000000 de valeurs.
- 16 partitions.
- DISTRIBUTED_SPARK_OK.

## Interfaces

- Spark Master : http://localhost:8080
- Worker 1 : http://localhost:8085
- Worker 2 : http://localhost:8086

## Airflow

DAG : smart_grid_pipeline

Tache : calculer_indicateurs_gold_spark

Statut final : SUCCESS.

## Limites

Le cluster distribue fonctionne sur une seule machine physique.

Le dataset final est destine a la demonstration.

Un benchmark sur plusieurs machines et des volumes plus
importants constitue une perspective future.
