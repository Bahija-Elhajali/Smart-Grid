# Smart-Grid





\# Smart Grid — Intelligent Energy Monitoring



> Plateforme Big Data distribuée pour la supervision énergétique, l'analyse de consommation et la détection intelligente des anomalies.



\## 1. Contexte académique



\- Université Ibn Zohr

\- Faculté des Sciences d'Agadir

\- Master Ingénierie Informatique et Systèmes Embarqués (IISE)

\- Deuxième année de Master

\- Module : Big Data

\- Année universitaire : 2026–2027



\## 2. Présentation du projet



Smart Grid est une plateforme Big Data permettant de collecter, stocker, traiter et analyser les données de consommation électrique provenant de compteurs intelligents.



Le système repose sur une architecture distribuée intégrant l'ingestion de données, un Data Lake organisé selon l'architecture Medallion, le traitement distribué avec Apache Spark, la détection d'anomalies par Machine Learning et la visualisation interactive des résultats.



L'ensemble de l'infrastructure est orchestré avec Docker Compose et Apache Airflow.



\## 3. Objectifs



\- Simuler les mesures de compteurs électriques intelligents.

\- Collecter les données via MQTT et Apache Kafka.

\- Construire un Data Lake Bronze, Silver et Gold.

\- Garantir la qualité et la cohérence des données.

\- Gérer les doublons et les mises à jour avec Apache Hudi.

\- Effectuer des traitements distribués avec Apache Spark.

\- Calculer des indicateurs de consommation énergétique.

\- Détecter les anomalies avec Spark MLlib.

\- Automatiser les traitements avec Apache Airflow.

\- Visualiser les résultats dans un dashboard interactif.



\## 4. Équipe et répartition des tâches



| Membre | Responsabilité |

|---|---|

| Bahija EL HAJALI | Ingestion MQTT et Apache Kafka |

| Noura ABAKRI | Data Lake, Apache Hudi et intégration technique |

| Salma BOUMART | Apache Spark et Data Analytics |

| Fatima Ezzahra BOUHARROUD | Machine Learning avec Spark MLlib |

| Khadija ANEJJAR | Dashboard et orchestration Apache Airflow |



\## 5. Architecture globale



```mermaid

flowchart TD

&#x20;   A\[Dataset UCI] --> B\[Simulateur de compteurs]

&#x20;   B --> C\[MQTT Mosquitto]

&#x20;   C --> D\[Passerelle MQTT Kafka]

&#x20;   D --> E\[Apache Kafka]

&#x20;   E --> F\[Bronze - JSON]

&#x20;   F --> G\[Silver - Apache Hudi]

&#x20;   G --> H\[Gold - Apache Hudi]

&#x20;   G --> I\[Spark Analytics]

&#x20;   G --> J\[Spark MLlib Random Forest]

&#x20;   I --> K\[Indicateurs Parquet]

&#x20;   J --> L\[Modele ML]

&#x20;   L --> M\[Predictions]

&#x20;   H --> N\[Dashboard Streamlit]

&#x20;   K --> N

&#x20;   M --> N

&#x20;   O\[Apache Airflow] -. Orchestration .-> F

&#x20;   O -. Orchestration .-> G

&#x20;   O -. Orchestration .-> H

&#x20;   O -. Orchestration .-> I

&#x20;   O -. Orchestration .-> J

&#x20;   P\[PostgreSQL] --- O

```



\## 6. Technologies utilisées



| Technologie | Utilisation |

|---|---|

| Python | Développement des traitements |

| MQTT / Mosquitto | Communication des compteurs |

| Apache Kafka 3.8.0 | Ingestion et transport des événements |

| MinIO / SILO | Stockage objet compatible S3 |

| Apache Hudi 1.0.2 | Gestion transactionnelle du Data Lake |

| Apache Spark 3.5.1 | Traitement distribué |

| PySpark | DataFrames, SQL et Structured Streaming |

| Spark MLlib | Machine Learning distribué |

| Apache Airflow 2.10.5 | Orchestration des traitements |

| PostgreSQL 16 | Métadonnées Airflow |

| Streamlit | Dashboard interactif |

| Plotly | Visualisation des données |

| Docker Compose | Déploiement de l'infrastructure |

| Git / GitHub | Gestion des versions |



\## 7. Architecture du Data Lake



\### Bronze Layer



Stockage des événements bruts provenant de Kafka au format JSON.



\- Conservation du contenu original.

\- Métadonnées Kafka : topic, partition et offset.

\- Checkpoint pour la reprise de l'ingestion.



\### Silver Layer



Stockage des données nettoyées et structurées avec Apache Hudi.



\- Validation du schéma.

\- Normalisation des timestamps.

\- Déduplication des mesures.

\- Gestion des révisions.

\- Upsert transactionnel.

\- Identification des données invalides et conflictuelles.

\- Mécanisme de quarantaine.



\### Gold Layer



Stockage des indicateurs énergétiques destinés à l'analyse.



\- Consommation moyenne par quartier.

\- Puissance minimale et maximale.

\- Tension et intensité moyennes.

\- Nombre de compteurs.

\- Nombre et taux d'anomalies.

\- Agrégations temporelles.



Des indicateurs analytiques complémentaires sont également produits au format Parquet.



\## 8. Traitement Spark distribué



Le projet utilise un cluster Apache Spark Standalone composé de :



\- Un Spark Master.

\- Deux Spark Workers.

\- Un Spark Runner pour la soumission des applications.

\- Quatre cœurs de calcul pour les exécuteurs.

\- Deux GiB de mémoire alloués aux exécuteurs.



Les traitements utilisent :



\- Spark DataFrames.

\- Spark SQL.

\- Spark Structured Streaming.

\- Spark MLlib.



Le fonctionnement distribué a été validé par un test de calcul portant sur un million de lignes générées, avec exécution effective sur les deux workers.



\## 9. Machine Learning



La détection des anomalies repose sur un modèle Random Forest Classifier.



\### Variables d'entrée



\- Active power.

\- Voltage.

\- Intensity.



\### Configuration



\- Nombre d'arbres : 100.

\- Profondeur maximale : 8.

\- Seed : 42.

\- Séparation chronologique des données.

\- Entraînement : 80 %.

\- Test : 20 %.

\- Pondération des classes pour gérer le déséquilibre.



\### Sorties



\- Classification normale ou anormale.

\- Probabilité d'anomalie.

\- Indicateurs de performance.

\- Importance des variables.

\- Sauvegarde du modèle dans le Data Lake.

\- Sauvegarde des prédictions au format Parquet.



\## 10. Orchestration Apache Airflow



Le DAG `smart\_grid\_pipeline` automatise les traitements suivants :



1\. Vérification de Spark et Docker.

2\. Ingestion Kafka vers Bronze.

3\. Transformation Bronze vers Silver Hudi.

4\. Agrégation Silver vers Gold Hudi.

5\. Calcul des indicateurs Spark.

6\. Entraînement du modèle Random Forest.

7\. Détection et sauvegarde des anomalies.

8\. Publication des métriques du dashboard.



Airflow utilise PostgreSQL comme base de métadonnées et LocalExecutor comme moteur d'exécution des tâches.



Les traitements Spark sont exécutés sur le cluster distribué.



\## 11. Dashboard



Le dashboard Streamlit permet de consulter :



\- Les indicateurs énergétiques globaux.

\- La consommation par quartier.

\- Les statistiques par compteur.

\- Les évolutions temporelles.

\- Les anomalies détectées.

\- Les probabilités d'anomalie.

\- Les performances du modèle ML.

\- La matrice de confusion.

\- L'importance des variables.

\- Les indicateurs de qualité des données.



Il propose également des filtres interactifs et l'export CSV des données sélectionnées.



\## 12. Structure du projet



```text

Smart-Grid/

├── ingestion/

├── data-lake/

│   ├── bronze/

│   ├── silver/

│   ├── gold/

│   └── config.py

├── Spark/

│   ├── spark/

│   ├── Dockerfile

│   └── test\_distributed.py

├── spark-mllib/

│   ├── train\_evaluate.py

│   └── predict.py

├── airflow/

│   ├── dags/

│   └── Dockerfile

├── dashboard/

│   ├── app.py

│   ├── requirements.txt

│   └── Dockerfile

├── data/

├── docker-compose.yml

├── .env.example

├── .gitignore

├── README.md

└── README\_SPARK.md

```



Le dossier `data/` contient le dataset local et n'est pas versionné dans Git.



\## 13. Déploiement



\### Prérequis



\- Docker Desktop ou Docker Engine.

\- Docker Compose V2.

\- Git.

\- Python pour le simulateur et la passerelle.

\- Connexion Internet pour les dépendances initiales.

\- Mémoire disponible suffisante pour les services distribués.



\### Configuration



Cloner le dépôt :



```bash

git clone https://github.com/Bahija-Elhajali/Smart-Grid.git

cd Smart-Grid

```



Créer un fichier `.env` à partir de `.env.example`.



Configurer les identifiants, les clés Airflow et les paramètres de stockage.



\### Démarrage



```bash

docker compose up -d --build

```



\### Vérification



```bash

docker compose ps -a

```



Une première installation nécessite également l'initialisation des ressources applicatives, notamment le bucket, le topic Kafka, le compte Airflow et les données sources.



\## 14. Interfaces disponibles



| Service | Adresse |

|---|---|

| Spark Master | http://localhost:8080 |

| Spark Worker 1 | http://localhost:8085 |

| Spark Worker 2 | http://localhost:8086 |

| Airflow | http://localhost:8084 |

| MinIO / SILO | http://localhost:9001 |

| Dashboard | http://localhost:8502 |

| Kafka | localhost:9092 |

| MQTT | localhost:1884 |



\## 15. Exécution du pipeline



```bash

docker compose exec airflow-scheduler airflow dags trigger smart\_grid\_pipeline

```



Suivre les traitements dans l'interface Airflow.



Consulter les résultats dans le dashboard après la réussite du pipeline.



\## 16. Résultats expérimentaux



Les premiers tests intégrés ont permis d'obtenir :



| Indicateur | Résultat |

|---|---:|

| Messages Kafka | 5 001 |

| Mesures uniques Silver | 5 000 |

| Doublons éliminés | 1 |

| Compteurs intelligents | 20 |

| Quartiers | 4 |

| Anomalies de référence | 211 |

| Groupes Gold Hudi | 24 |

| Workers Spark | 2 |

| Services Docker Compose | 12 |



\### Performances du modèle de référence



| Métrique | Résultat |

|---|---:|

| Accuracy | 99,80 % |

| Precision | 100 % |

| Recall | 95,45 % |

| F1-score | 97,67 % |

| ROC-AUC | 1,00 |



Ces performances correspondent à une évaluation expérimentale sur un jeu de données contenant des anomalies simulées.



Les résultats peuvent varier lors des nouveaux entraînements distribués.



\## 17. Persistance et sécurité



Les volumes Docker permettent de conserver :



\- Les données Kafka.

\- Les données du Data Lake.

\- Les métadonnées PostgreSQL.

\- Les logs Airflow.

\- Le cache des dépendances Spark.



Le fichier `.env` contenant les identifiants et les clés ne doit jamais être publié sur GitHub.



Ne pas utiliser `docker compose down -v` si les données doivent être conservées.



Cette architecture est destinée à un environnement académique local. Une mise en production nécessiterait des mécanismes supplémentaires de sécurité, de supervision et de haute disponibilité.



\## 18. Perspectives



\- Déploiement sur plusieurs machines physiques.

\- Augmentation du volume de données.

\- Intégration de compteurs IoT réels.

\- Prédiction de la consommation énergétique.

\- Clustering des profils de consommation.

\- Détection continue des anomalies.

\- Renforcement de la sécurité.

\- Supervision et monitoring avancés.



\---



Projet académique — Master IISE

Faculté des Sciences d'Agadir — Université Ibn Zohr

2026–2027
