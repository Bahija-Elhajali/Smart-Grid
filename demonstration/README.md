\# Smart Grid — Guide de démonstration



\## 1. Objectif



Démontrer le fonctionnement de la chaîne Big Data Smart Grid à travers trois scénarios validés, sans réexécuter l'intégralité du pipeline.



\## 2. Scénarios validés



| Test | Compteur | Offset Kafka | Résultat |

|---|---|---|---|

| Mesure normale | M002 | 9 | NORMAL |

| Mesure anormale | M002 | 1556 | ANOMALY — 99,9887 % |

| Mesure dupliquée | M001 | 0 et 1 | Une seule mesure dans Silver |



Topic Kafka : `releves-final`



Partition : 1



\## 3. Fichiers de démonstration



\- `demo\_kafka.ps1` : lecture directe des messages Kafka.

\- `trace\_mesures.py` : vérification de la traçabilité Bronze, Silver et ML.

\- `trace\_doublon.py` : vérification de la déduplication.

\- `resultats\_mesures.txt` : résultats enregistrés des tests normal et anormal.

\- `resultats\_doublon.txt` : résultats enregistrés du test de déduplication.



\## 4. Interfaces



| Interface | Adresse |

|---|---|

| SILO | http://localhost:9001 |

| Spark Master | http://localhost:8080 |

| Spark Worker 1 | http://localhost:8085 |

| Spark Worker 2 | http://localhost:8086 |

| Airflow | http://localhost:8084 |

| Dashboard | http://localhost:8502 |



\## 5. Résultats validés



\- Bronze : 5 001 messages.

\- Silver : 5 000 mesures uniques.

\- Gold : 24 agrégats journaliers.

\- Anomalies simulées : 211.

\- Anomalies prédites : 209.

\- Accuracy sur le jeu de test : 99,8 %.

\- Précision : 100 %.

\- Recall : 95,5 %.

\- F1-score : 97,7 %.



\## 6. Organisation de la démonstration



La démonstration combine une lecture directe des messages Kafka, la consultation des interfaces opérationnelles et les preuves enregistrées des traitements précédemment exécutés.



Les scripts de vérification sont disponibles pour reproduire les tests.



Les anomalies sont synthétiques. La démonstration ne nécessite ni nouvel entraînement du modèle ni réexécution complète du DAG.

