# Import du module principal Airflow pour définir un DAG
from airflow import DAG

# Import de l'opérateur Python pour exécuter des fonctions Python
from airflow.operators.python import PythonOperator

# Permet de gérer les dates et horaires
from datetime import datetime

# Bibliothèque pour faire des requêtes HTTP vers une API
import requests

# Bibliothèque pour interagir avec une base SQLit
import sqlite3


# URL de l'API Open Data Vélib (limité à 100 stations)
API_URL = "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/velib-disponibilite-en-temps-reel/records?limit=100"




# TÂCHE 1 : EXTRACTION



def extract_data():
    # Message affiché dans les logs Airflow
    print("Récupération des données Vélib depuis l'API...")

    # Envoi d'une requête HTTP GET vers l'API
    response = requests.get(API_URL)

    # Conversion de la réponse JSON en dictionnaire Python
    data = response.json()

    # On retourne uniquement la liste des stations
    # Cette valeur sera transmise à la tâche suivante via XCom
    return data["results"]




# TÂCHE 2 : TRANSFORMATION + CHARGEMENT


def transform_and_load(ti):

    # Récupération des données envoyées par la tâche extract via XCom
    stations = ti.xcom_pull(task_ids="extract")

    print("Transformation des données...")

    # Connexion à la base SQLite (créée si elle n'existe pas)
    conn = sqlite3.connect("/opt/airflow/data/velib.db")

    # Création d'un curseur pour exécuter des requêtes SQL
    cursor = conn.cursor()

    # Création de la table si elle n'existe pas
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS velib (
            station_name TEXT,
            velos_disponibles INTEGER,
            bornes_disponibles INTEGER,
            capacite INTEGER,
            taux_disponibilite REAL,
            categorie TEXT,
            timestamp_ingestion TEXT
        )
    """)

    # Parcours de chaque station récupérée
    for station in stations:

        # On garde uniquement les stations actives (location possible)
        if station["is_renting"] != "OUI":
            continue

        # Récupération des informations utiles
        nom = station["name"]
        velos = station["numbikesavailable"]
        bornes = station["numdocksavailable"]
        capacite = station["capacity"]

        # Éviter une division par zéro
        if capacite == 0:
            continue

        # Calcul du taux de disponibilité
        taux = velos / capacite

        # Classification métier selon disponibilité
        if velos == 0:
            categorie = "Vide"
        elif taux < 0.3:
            categorie = "Faible"
        else:
            categorie = "Correcte"

        # Insertion des données dans la table
        cursor.execute("""
            INSERT INTO velib
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            nom,
            velos,
            bornes,
            capacite,
            taux,
            categorie,
            datetime.now().isoformat()  # Date/heure d'ingestion
        ))

    # Sauvegarde des modifications dans la base
    conn.commit()

    # Fermeture propre des connexions
    cursor.close()
    conn.close()

    print("Données transformées et insérées dans SQLite.")




# DÉFINITION DU DAG


with DAG(
    dag_id="pipeline_velib",          # Nom du pipeline
    start_date=datetime(2024, 1, 1),  # Date de départ du DAG
    schedule_interval="*/1 * * * *",  # Exécution toutes les 5 minutes
    catchup=False                     # Ne rejoue pas les exécutions passées
) as dag:

    # Déclaration de la tâche d'extraction
    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_data
    )

    # Déclaration de la tâche transformation + chargement
    transform_load = PythonOperator(
        task_id="transform_load",
        python_callable=transform_and_load
    )

    # Définition de l'ordre d'exécution des tâches
    extract >> transform_load
