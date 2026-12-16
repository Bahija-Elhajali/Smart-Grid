# Tâche 5 — Airflow et tableau de bord Smart Grid

Ce dossier ajoute l'orchestration avec Apache Airflow et un tableau de bord Streamlit au projet Smart Grid Big Data. Les scripts Kafka, Data Lake, Hudi et MLlib des autres membres sont conservés.

## 1. Contenu de ma partie

- `airflow/Dockerfile` : construit Airflow avec le client Docker.
- `airflow/dags/smart_grid_pipeline.py` : définit l'ordre d'exécution des traitements.
- `dashboard/app.py` : affiche les métriques MLlib et les prédictions stockées dans MinIO.
- `dashboard/Dockerfile` et `dashboard/requirements.txt` : construisent le tableau de bord.
- `docker-compose.yml` : démarre les services existants ainsi qu'Airflow et le dashboard.

## 2. Avant de démarrer

1. Installer et démarrer Docker Desktop.
2. Ouvrir PowerShell dans le dossier `Smart-Grid-prepared`.
3. Vérifier que le fichier `.env` est présent à la racine.
4. Le dataset UCI `household_power_consumption.txt` n'est pas inclus dans cette archive. Il faut le placer dans `ingestion/data/` avant de lancer le simulateur, conformément au README du dossier `ingestion`.
5. Vérifier que les services Docker déjà utilisés par le groupe ne sont pas lancés dans un autre projet avec les mêmes noms ou ports.

Le projet consomme beaucoup de mémoire. Si Docker Desktop manque de mémoire, augmenter la mémoire allouée à WSL2/Docker Desktop avant de construire les images.

## 3. Vérifier la configuration Compose

Dans PowerShell, depuis la racine du projet :

```powershell
docker compose config
```

Cette commande vérifie la syntaxe et l'organisation du fichier Compose sans démarrer les conteneurs. Si elle affiche une erreur, ne pas lancer la construction avant de la corriger.

## 4. Construire et démarrer les services

```powershell
docker compose up -d --build
```

Vérifier ensuite les conteneurs :

```powershell
docker compose ps
```

Consulter les journaux si un service ne démarre pas :

```powershell
docker compose logs --tail=100 airflow
docker compose logs --tail=100 dashboard
```

## 5. Démarrer la collecte de données

La tâche Bronze lit les messages du topic Kafka `releves`. Avant de déclencher le DAG, démarrer la collecte décrite dans `ingestion/README.md` : préparer le dataset, lancer la passerelle MQTT vers Kafka, puis le simulateur. La passerelle doit être démarrée avant le simulateur.

Vérifier que Kafka reçoit des messages avec la commande indiquée dans `ingestion/README.md` avant de lancer Airflow.

## 6. Ouvrir Airflow et exécuter le DAG

Ouvrir dans le navigateur :

`http://localhost:8080`

Avec le mode `standalone`, Airflow crée un compte administrateur local. Récupérer le mot de passe généré dans les journaux :

```powershell
docker compose logs airflow
```

Dans l'interface Airflow :

1. Repérer le DAG `smart_grid_pipeline`.
2. L'activer si nécessaire.
3. Cliquer sur **Trigger DAG** pour lancer le pipeline.
4. Suivre les tâches dans la vue Graph ou Grid.

Le DAG exécute les étapes dans cet ordre :

1. `verifier_spark_et_docker` : vérifie que Spark répond.
2. `kafka_vers_bronze` : lit les messages Kafka et écrit les fichiers Bronze dans MinIO.
3. `bronze_vers_silver_hudi` : nettoie les mesures et écrit Silver Hudi ainsi que la quarantaine.
4. `silver_vers_gold_hudi` : agrège les mesures par quartier et par date et écrit Gold Hudi.
5. `entrainer_random_forest` : entraîne le modèle, sauvegarde le modèle dans MinIO et les métriques dans `spark-mllib/results/metrics.json`.
6. `detecter_anomalies_et_sauvegarder` : produit les prédictions et les sauvegarde en Parquet dans MinIO.

Le DAG est déclenché manuellement (`schedule=None`). Il ne lance pas lui-même le simulateur MQTT/Kafka : la collecte doit déjà être en cours.

## 7. Ouvrir le tableau de bord

Ouvrir :

`http://localhost:8501`

Le tableau de bord présente les métriques du modèle (Accuracy, Precision, Recall et F1-score), le nombre de mesures, le nombre d'anomalies, la répartition des statuts, les résultats par quartier lorsqu'ils sont disponibles et un aperçu des prédictions.

Les métriques locales apparaissent après la réussite de l'entraînement. Les graphiques de prédiction apparaissent après la réussite de la dernière tâche Airflow et l'écriture des fichiers Parquet dans MinIO. Le tableau de bord actualise son cache toutes les 60 secondes.

## 8. Commandes utiles

```powershell
# État des conteneurs
docker compose ps

# Journaux Airflow
docker compose logs -f airflow

# Journaux du dashboard
docker compose logs -f dashboard

# Arrêter les conteneurs sans supprimer les données persistantes
docker compose down
```

Ne pas utiliser `docker compose down -v` sauf si l'on veut volontairement supprimer les volumes persistants Kafka et MinIO.

## 9. Points à connaître / limites

- Le DAG appelle les scripts Spark existants à l'intérieur du conteneur `smartgrid-spark-master` via le socket Docker monté dans Airflow.
- Les traitements Silver et Gold sont lancés avec l'écriture activée. Ils modifient donc les tables Hudi dans MinIO.
- Le script MLlib attend que Silver V2 contienne des mesures normales et des anomalies. Si l'une des deux classes manque, l'entraînement échoue ; vérifier les données en amont.
- Les fichiers de prédiction sont lus depuis `s3://smartgrid-lake/ml/predictions/anomaly_detection/` via l'API S3 de MinIO.
- Le dataset UCI n'est pas inclus dans l'archive d'origine.
- L'archive contient les fichiers de configuration et le code de ma partie, mais le démarrage complet doit être validé sur la machine qui héberge le projet et avec les données réelles du groupe.
