# Smart Grid – Data Engineering avec Apache Spark

## 1. Présentation

Cette partie du projet Smart Grid est consacrée à l'ingénierie et au traitement des données électriques avec Apache Spark.

L'objectif est de collecter les mesures électriques transmises par Kafka, de les stocker dans MinIO, de les nettoyer, de les transformer et de produire des données agrégées destinées à l'analyse.

## 2. Architecture

```text
Simulateur Python
       |
       v
 MQTT / Mosquitto
       |
       v
 Passerelle MQTT-Kafka
       |
       v
 Kafka (topic: releves)
       |
       v
 Apache Spark
       |
       v
     MinIO
       |
       +---- Bronze : données brutes
       |
       +---- Silver : données nettoyées
       |          |
       |          +---- Quarantine : données invalides et conflits
       |
       +---- Gold : données agrégées
                    |
                    v
                 Spark SQL
```

## 3. Technologies utilisées

- **Apache Spark 3.5.1 / PySpark** : traitement distribué des données.
- **Apache Kafka** : transmission et gestion des messages.
- **MQTT / Mosquitto** : communication avec le simulateur.
- **MinIO** : stockage objet compatible S3.
- **Apache Hudi 1.0.2** : stockage des tables Silver et Gold.
- **Docker / Docker Compose** : environnement d'exécution.
- **Python** : développement des scripts de traitement.

## 4. Travail réalisé

### 4.1. Configuration de l'environnement

- Configuration de Spark et de ses dépendances.
- Connexion entre Spark et MinIO via S3A.
- Intégration de Kafka avec Spark.
- Déploiement des services avec Docker.

### 4.2. Ingestion Kafka vers Bronze

Le script `data-lake/bronze/kafka_to_bronze.py` lit les messages du topic Kafka `releves` et les stocke au format JSON dans MinIO.

Chemin de stockage :

```text
s3a://smartgrid-lake/bronze/releves/
```

Résultat validé : **157 426 messages ingérés**.

### 4.3. Transformation Bronze vers Silver

Le script `data-lake/silver/bronze_to_silver_v2.py` réalise :

- Extraction des données JSON.
- Conversion et préparation des types.
- Validation des mesures.
- Détection des doublons exacts.
- Détection des conflits.
- Orientation des données invalides ou conflictuelles vers Quarantine.
- Écriture des données retenues au format Apache Hudi.

Chemins :

```text
s3a://smartgrid-lake/silver/mesures_hudi_v2
s3a://smartgrid-lake/quarantine/silver_conflicts_v2
```

Résultats observés :

| Indicateur | Résultat |
|---|---:|
| Messages Bronze | 157 426 |
| Enregistrements invalides | 1 |
| Groupes de conflits | 24 370 |
| Lignes impliquées dans les conflits | 93 314 |
| Lignes en quarantaine | 93 315 |
| Lignes conservées dans Silver | 63 150 |

**Remarque :** les conflits nécessitent une règle métier de résolution. Les anciennes données ne contiennent pas toutes un véritable champ `revision`.

### 4.4. Analyse des conflits

Le script `data-lake/silver/analyser_conflits.py` permet d'examiner les groupes de mesures ayant plusieurs valeurs différentes pour une même clé métier.

L'analyse utilise notamment les offsets Kafka pour distinguer les messages.

### 4.5. Transformation Silver vers Gold

Le script `data-lake/gold/silver_to_gold_v2.py` calcule des indicateurs par quartier et par date :

- Nombre de mesures.
- Puissance active moyenne.
- Puissance active maximale.

Destination :

```text
s3a://smartgrid-lake/gold/consommation_quartier_v2
```

Résultat validé : **272 groupes d'agrégation**.

### 4.6. Analyses avec Spark SQL

Le script `Spark/spark_sql.py` exploite la couche Gold et réalise :

- Analyse de la consommation par quartier.
- Analyse des mesures par date.
- Identification des puissances maximales.

### 4.7. Spark Structured Streaming

Un traitement continu lit les nouveaux messages Kafka et les stocke dans MinIO.

Destination :

```text
s3a://smartgrid-lake/bronze/releves_streaming/
```

Un dossier de checkpoint permet de mémoriser la progression du traitement.

La chaîne suivante a été testée :

```text
Simulateur → MQTT → Kafka → Spark Streaming → MinIO
```

## 5. Structure des dossiers concernés

```text
data-lake/
├── config.py
├── bronze/
│   ├── kafka_to_bronze.py
│   └── kafka_streaming.py
├── silver/
│   ├── bronze_to_silver_v2.py
│   └── analyser_conflits.py
└── gold/
    └── silver_to_gold_v2.py

Spark/
└── spark_sql.py
```

## 6. Commandes principales

### Vérifier les conteneurs

```powershell
docker ps
```

### Vérifier les offsets Kafka

```powershell
docker exec smartgrid-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic releves
```

### Exécuter l'ingestion Bronze

```powershell
docker exec smartgrid-spark-master /opt/spark/bin/spark-submit /opt/spark/data-lake/bronze/kafka_to_bronze.py
```

### Exécuter Bronze vers Silver

```powershell
docker exec -e DRY_RUN=false -e ALLOW_SILVER_WRITE=true -e ALLOW_QUARANTINE_WRITE=true smartgrid-spark-master /opt/spark/bin/spark-submit /opt/spark/data-lake/silver/bronze_to_silver_v2.py
```

### Exécuter Silver vers Gold

```powershell
docker exec -e DRY_RUN=false smartgrid-spark-master /opt/spark/bin/spark-submit /opt/spark/data-lake/gold/silver_to_gold_v2.py
```

### Exécuter les analyses Spark SQL

```powershell
docker exec smartgrid-spark-master /opt/spark/bin/spark-submit /tmp/spark_sql.py
```

## 7. Résultats obtenus

Les principaux traitements ont été exécutés et validés :

- Ingestion de 157 426 messages Kafka dans Bronze.
- Écriture Hudi dans Silver et Quarantine.
- Production de 272 groupes d'agrégation dans Gold.
- Exécution des analyses Spark SQL.
- Test de la chaîne Structured Streaming jusqu'à MinIO.

## 8. Perspectives d'amélioration

- Ajouter un identifiant unique et stable à chaque événement.
- Définir une véritable stratégie de versionnement des mesures.
- Formaliser une règle métier de résolution des conflits.
- Optimiser les performances du Streaming.
- Renforcer le suivi de la qualité des données.

