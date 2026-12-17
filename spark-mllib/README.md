# Smart Grid - Spark MLlib Anomaly Detection

## Responsable

Fatima Ezzahra BOUHARROUD - Master IISE

## Objectif

Detecter les anomalies de consommation electrique
avec Apache Spark MLlib et Random Forest.

## Source des donnees

    s3a://smartgrid-final/silver/mesures_hudi_v2

## Variables du modele

| Variable | Description |
|---|---|
| active_power | Puissance active en kW |
| voltage | Tension en volts |
| intensity | Intensite en amperes |
| is_anomaly | Label : 0 normal, 1 anomalie |

Le label is_anomaly ne fait pas partie des variables
explicatives du modele.

## Configuration Random Forest

| Parametre | Valeur |
|---|---|
| Algorithme | RandomForestClassifier |
| Nombre arbres | 100 |
| Profondeur maximale | 8 |
| Seed | 42 |
| Preparation | VectorAssembler |
| Equilibrage | Poids des classes |
| Separation | Chronologique |

## Scripts

- train_evaluate.py : preparation, entrainement et evaluation.
- predict.py : prediction et sauvegarde des resultats.
- requirements.txt : dependances Python.

## Separation des donnees

La separation chronologique permet de conserver les
horodatages distincts entre le train et le test.

Date de separation : 2006-12-20 21:24:00

| Dataset | Total | Normal | Anomalie |
|---|---:|---:|---:|
| Complet | 5000 | 4789 | 211 |
| Train | 4000 | 3833 | 167 |
| Test | 1000 | 956 | 44 |

- Entrainement : 80 %.
- Test : 20 %.

## Poids des classes

| Classe | Poids |
|---|---:|
| Normal | 0.5217845 |
| Anomalie | 11.9760479 |

Les poids sont calcules uniquement sur le train.

## Resultats de evaluation

| Metrique | Resultat |
|---|---:|
| Accuracy | 99.80 % |
| Baseline accuracy | 95.60 % |
| Precision | 100 % |
| Recall | 95.45 % |
| F1-score | 97.67 % |
| ROC-AUC | 1.00 |
| PR-AUC | 1.00 |

## Matrice de confusion

| Classe reelle | Normal predit | Anomalie predite |
|---|---:|---:|
| Normal | 956 | 0 |
| Anomalie | 2 | 42 |

Le modele detecte 42 anomalies parmi les 44 anomalies
presentes dans le dataset de test.

## Importance des variables

| Variable | Importance |
|---|---:|
| active_power | 78.08 % |
| intensity | 17.55 % |
| voltage | 4.37 % |

## Stockage du modele

    s3a://smartgrid-final/models/smartgrid_anomaly_random_forest

## Metriques

Fichier genere :

    spark-mllib/results/metrics.json

Preuve de validation conservee dans Git :

    docs/validation/ml_metrics_final.json

## Predictions

Destination Parquet :

    s3a://smartgrid-final/ml/predictions/anomaly_detection

Champs produits :

- predicted_anomaly
- anomaly_probability
- anomaly_status
- prediction_time

Protection des ecritures :

    ALLOW_ML_PREDICTIONS_WRITE

## Resultats des predictions

- 5000 mesures traitees.
- 4791 predictions normales.
- 209 anomalies predites.
- Taux anomalies predites : 4.18 %.

Les predictions couvrent le dataset complet.

Les performances du modele sont evaluees uniquement
sur les 1000 mesures du dataset de test.

## Orchestration Airflow

DAG : smart_grid_pipeline

| Tache | Statut final |
|---|---|
| entrainer_random_forest | SUCCESS |
| detecter_anomalies_et_sauvegarder | SUCCESS |
| publier_metriques_dashboard | SUCCESS |

## Integration Dashboard

Le dashboard exploite les metriques, les predictions,
les probabilites, la matrice de confusion et
les importances des variables.

## Limites et perspectives

Les anomalies sont injectees artificiellement.

Les performances obtenues ne constituent pas une
validation sur un reseau electrique reel.

Perspectives :

- Evaluation sur des anomalies reelles.
- Comparaison avec autres algorithmes.
- Detection des anomalies temporelles.
- Surveillance de la derive des donnees.
- Clustering des profils de consommation.
