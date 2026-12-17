# Smart Grid - Data Ingestion

## Responsable

Bahija EL HAJALI - Master IISE

## Objectif

Simulation de compteurs electriques intelligents et transmission
des mesures vers Apache Kafka via MQTT.

## Architecture

Dataset UCI -> Simulateur -> MQTT -> Passerelle -> Kafka -> Bronze

## Configuration finale

| Parametre | Valeur |
|---|---|
| Topic Kafka | releves-final |
| Partitions | 3 |
| Kafka externe | localhost:9092 |
| Kafka interne | kafka:29092 |
| MQTT externe | localhost:1884 |
| MQTT interne | mqtt:1883 |
| Compteurs | 20 |
| Quartiers | 4 |
| Frequence simulee | 30 minutes |
| Format | JSON |

## Dataset

UCI Individual Household Electric Power Consumption.

Chemin depuis la racine du projet :

    data/household_power_consumption.txt

Le dataset est conserve localement et ignore par Git.

## Schema des messages

- meter_id : identifiant du compteur.
- quartier : quartier Q1 a Q4.
- timestamp : horodatage de la mesure.
- revision : version de la mesure.
- active_power : puissance active en kW.
- voltage : tension en volts.
- intensity : intensite en amperes.
- is_anomaly : label normal ou anomalie.

## Simulation

La generation est deterministe.

Les anomalies sont injectees artificiellement en multipliant
la puissance active par cinq.

Le taux injection est configurable via ANOMALY_RATE.

## Fichiers

- simulateur.py : simulation des compteurs.
- passerelle.py : transmission MQTT vers Kafka.
- mosquitto.conf : configuration MQTT.
- test_kafka.py : test Kafka.

Le Docker Compose officiel se trouve a la racine du projet.

## Resultats valides

- 5001 messages bruts.
- 5000 mesures distinctes.
- 1 doublon.
- 20 compteurs.
- 4 quartiers.
- 211 anomalies distinctes.
- Taux anomalies observe : 4.22 %.

## Integration

Kafka alimente la couche Bronze du Data Lake.

Airflow orchestre les traitements en aval de Kafka.

Le simulateur et la passerelle sont executes separement
uniquement lorsque de nouvelles donnees sont necessaires.
