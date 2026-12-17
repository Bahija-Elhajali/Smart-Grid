# Smart Grid - Intelligent Energy Monitoring

## Responsable

Khadija ANEJJAR - Master IISE

## Objectif

Visualiser les mesures electriques, les indicateurs
energetiques et les predictions du modele Random Forest
dans une interface interactive.

## Technologies

- Python 3.11
- Streamlit
- Plotly
- Pandas
- PyArrow
- Boto3
- Stockage SILO compatible S3
- Docker Compose

## Fichiers

- app.py : application Streamlit.
- requirements.txt : dependances Python.
- Dockerfile : image du dashboard.

## Sources de donnees

Bucket : smartgrid-final

Indicateurs analytiques :

    gold/spark_indicators_v2/

Predictions ML :

    ml/predictions/anomaly_detection/

Metriques du modele :

    spark-mllib/results/metrics.json

## Fonctionnalites

- Indicateurs globaux de consommation.
- Filtres par quartier, compteur et date.
- Visualisation des mesures normales et anomalies.
- Comparaison des quartiers.
- Distribution des puissances electriques.
- Statistiques de tension et intensite.
- Analyse individuelle des compteurs.
- Indicateurs Gold Analytics.
- Alertes et probabilites d'anomalie.
- Matrice de confusion.
- Importance des variables du modele.
- Export CSV.
- Actualisation automatique.
- Informations de qualite des donnees.

## Resultats de reference

| Indicateur | Valeur |
|---|---:|
| Mesures disponibles | 5000 |
| Compteurs | 20 |
| Quartiers | 4 |
| Anomalies reelles injectees | 211 |
| Anomalies predites | 209 |
| Puissance moyenne | 1.979 kW |
| Puissance maximale | 33.984 kW |

Les indicateurs affiches peuvent varier selon les filtres.

## Performances du modele

| Metrique | Valeur |
|---|---:|
| Accuracy | 99.80 % |
| Precision | 100 % |
| Recall | 95.45 % |
| F1-score | 97.67 % |

Ces metriques correspondent au dataset de test.

## Interface

    http://localhost:8502

## Integration

Le dashboard lit les predictions et les indicateurs
Parquet produits par les traitements Spark.

Les metriques du modele sont publiees par Airflow.

Le dashboard ne declenche pas l'entrainement du modele.

## Validation

- Application Streamlit operationnelle.
- Connexion au stockage S3 validee.
- Chargement des predictions valide.
- Affichage des metriques ML valide.
- Affichage des indicateurs energetiques valide.

Les tests exhaustifs des filtres, de l'export CSV
et de l'actualisation automatique restent a finaliser.

## Limites

Les donnees proviennent d'une simulation.

Les anomalies sont injectees artificiellement.

Le dashboard constitue un prototype academique
et non un systeme industriel de supervision.
