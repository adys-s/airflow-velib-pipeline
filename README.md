# Airflow Velib Pipeline

Pipeline de données avec Apache Airflow qui récupère les données Vélib depuis une API, les transforme et les stocke dans une base SQLite.

## Technologies utilisées
- Apache Airflow
- Python
- Docker
- SQLite

##  Fonctionnement
1. Extraction des données depuis l'API Vélib
2. Transformation des données (calcul du taux de disponibilité)
3. Chargement dans une base SQLite

## Lancer le projet

```bash
docker compose up -d
```
Accès à Airflow :
http://localhost:8080

## Use case

Orchestration d’un pipeline de données API → transformation → stockage.

## Amélioration possible
Déploiement automatique avec GitHub Actions
