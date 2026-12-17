@'

\# Bronze — Raw Data Ingestion



\## Objectif



Collecter les messages Kafka bruts dans le stockage SILO compatible S3.



\## Scripts



\- kafka\_to\_bronze.py : ingestion Spark Structured Streaming.

\- verify\_bronze\_final.py : verification des volumes et doublons.



\## Configuration



\- Topic Kafka : releves-final

\- Bucket : smartgrid-final

\- Destination : bronze/releves/

\- Checkpoint : checkpoints/bronze\_kafka/

\- Mode : AvailableNow



\## Resultats valides



\- 5001 messages bruts.

\- 5000 messages distincts.

\- 1 doublon.



\## Airflow



Tache : kafka\_vers\_bronze

Statut : SUCCESS



Responsable : Noura ABAKRI

'@ | Set-Content data-lake/bronze/README.md -Encoding UTF8
