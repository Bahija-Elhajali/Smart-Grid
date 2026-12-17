@'

\# Silver — Data Quality \& Apache Hudi V2



\## Objectif



Nettoyer, valider, dedupliquer et versionner les mesures electriques.



\## Scripts



\- bronze\_to\_silver\_v2.py : transformation et ecriture Hudi.

\- verify\_silver\_final.py : validation des mesures.



\## Configuration



\- Table : mesures\_silver

\- Type : COPY\_ON\_WRITE

\- Operation : UPSERT

\- Record key : record\_key

\- Precombine field : revision

\- Record merge mode : EVENT\_TIME\_ORDERING



Destination : s3a://smartgrid-final/silver/mesures\_hudi\_v2



\## Quarantine



Les variantes conflictuelles et les mesures invalides sont isolees.



Destination : quarantine/silver\_conflicts\_v2



\## Protection des ecritures



\- DRY\_RUN=false

\- ALLOW\_SILVER\_WRITE=true

\- ALLOW\_QUARANTINE\_WRITE=true pour la quarantaine.



\## Resultats valides



\- 5000 mesures uniques.

\- 20 compteurs.

\- 4 quartiers.

\- 4789 mesures normales.

\- 211 anomalies.

\- Taux anomalies : 4.22 %.

\- Aucun doublon de cle metier.



Les tests de versioning et de conflits ont ete realises

separement sur des donnees experimentales.



\## Airflow



Tache : bronze\_vers\_silver\_hudi

Statut : SUCCESS



Responsable : Noura ABAKRI

'@ | Set-Content data-lake/silver/README.md -Encoding UTF8
