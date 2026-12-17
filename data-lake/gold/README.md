@'

\# Gold — Energy Analytics \& Apache Hudi V2



\## Objectif



Produire des indicateurs energetiques par quartier et par date.



\## Scripts



\- silver\_to\_gold\_v2.py : agregation et ecriture Hudi.

\- verify\_gold\_final.py : validation des indicateurs.



\## Configuration



\- Source : silver/mesures\_hudi\_v2

\- Destination : gold/consommation\_quartier\_v2

\- Type : COPY\_ON\_WRITE

\- Operation : UPSERT



\## Indicateurs



\- Nombre de mesures et de compteurs.

\- Puissance moyenne, maximale et minimale.

\- Tension moyenne.

\- Intensite moyenne.

\- Nombre et taux anomalies.



\## Resultats valides



\- 24 agregations journalieres.

\- 4 quartiers.

\- 6 jours.

\- 5000 mesures.

\- 211 anomalies.

\- Puissance moyenne : 1.979 kW.

\- Puissance maximale : 33.984 kW.



| Quartier | Mesures | Puissance moyenne | Anomalies |

|---|---:|---:|---:|

| Q1 | 1250 | 1.927 kW | 50 |

| Q2 | 1250 | 2.038 kW | 57 |

| Q3 | 1250 | 1.915 kW | 47 |

| Q4 | 1250 | 2.037 kW | 57 |



\## Integration analytique



Les indicateurs Parquet complementaires sont disponibles dans

gold/spark\_indicators\_v2/.



\## Protection des ecritures



\- DRY\_RUN=false

\- ALLOW\_GOLD\_WRITE=true



\## Airflow



Tache : silver\_vers\_gold\_hudi

Statut : SUCCESS



Responsable : Noura ABAKRI

'@ | Set-Content data-lake/gold/README.md -Encoding UTF8
