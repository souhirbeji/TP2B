# TP 2B — Pipeline Open-Meteo vers PostgreSQL avec Airflow

## Description

Ce projet implémente un pipeline de données complet orchestré avec Apache Airflow.

Le pipeline récupère des données météo depuis l'API Open-Meteo, les transforme dans un format exploitable puis les charge dans PostgreSQL. Une table de suivi permet également de tracer chaque exécution du pipeline.

## Architecture

```text
Open-Meteo API
       ↓
Extract
       ↓
Validate
       ↓
Transform
       ↓
Load PostgreSQL
       ↓
Ingestion Log
```

## Fonctionnalités

* Récupération des données météo depuis Open-Meteo
* Support de plusieurs villes
* Validation des données avant transformation
* Transformation vers un schéma métier cohérent
* Chargement automatique dans PostgreSQL
* Journalisation des exécutions
* Pipeline paramétrable
* Orchestration avec Apache Airflow

## Structure du projet

```text
tp-pipeline/
│
├── dags/
│   └── weather_postgres_pipeline.py
│
├── data/
│   ├── raw/
│   └── prepared/
│
├── logs/
│
├── plugins/
│
├── sql/
│   └── init_weather_tables.sql
│
├── docker-compose.yml
├── requirements.txt
├── .env
└── README.md
```

## DAG

Le pipeline est composé des tâches suivantes :

### extract_weather_to_file

* Appel de l'API Open-Meteo
* Récupération des données météo
* Sauvegarde du JSON brut

### validate_raw_weather

* Vérification de la présence des champs obligatoires
* Validation de la structure des données

### prepare_forecast_rows

* Sélection des champs utiles
* Transformation des données
* Préparation du schéma cible

### load_forecast_to_postgres

* Création des tables si nécessaire
* Chargement des données dans PostgreSQL

### write_pipeline_log

* Enregistrement des informations d'exécution
* Suivi des chargements

## Schéma PostgreSQL

### Table : open_meteo_daily_forecast

| Colonne              | Description                |
| -------------------- | -------------------------- |
| city_name            | Nom de la ville            |
| forecast_date        | Date de prévision          |
| temp_current_c       | Température actuelle       |
| temp_max_c           | Température maximale       |
| temp_min_c           | Température minimale       |
| precipitation_sum_mm | Précipitations             |
| weathercode          | Code météo                 |
| sunrise_local        | Heure de lever du soleil   |
| sunset_local         | Heure de coucher du soleil |

### Table : ingestion_log

| Colonne        | Description               |
| -------------- | ------------------------- |
| dag_id         | Nom du DAG                |
| run_id         | Identifiant d'exécution   |
| execution_date | Date d'exécution          |
| rows_loaded    | Nombre de lignes chargées |
| status         | Statut du chargement      |
| duration_sec   | Durée du traitement       |

## Villes disponibles

* Paris
* Lyon
* Marseille
* Bordeaux
* Lille
* Nantes

## Lancement

### Démarrage des services

```bash
docker compose up -d
```

### Vérification des conteneurs

```bash
docker ps
```

### Accès à Airflow

```text
http://localhost:8081
```

Identifiants :

```text
admin
admin
```

## Vérification du pipeline

### Vérifier les données météo

```sql
SELECT * FROM open_meteo_daily_forecast;
```

### Vérifier les logs d'ingestion

```sql
SELECT * FROM ingestion_log;
```

## Technologies utilisées

* Python
* Apache Airflow 2.9
* PostgreSQL
* Docker
* Open-Meteo API

## Auteur

TP Data Engineering — Pipeline API → Transformation → PostgreSQL
