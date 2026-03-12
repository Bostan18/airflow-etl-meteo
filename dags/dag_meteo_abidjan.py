# -*- coding: utf-8 -*-
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import psycopg2
from psycopg2.extras import execute_values
import pandas as pd

# ============================================
# CONFIGURATION
# ============================================
DB_CONFIG = {
    "host":     "host.docker.internal",  # accès PostgreSQL depuis Docker
    "port":     5432,
    "database": "data_engineer",
    "user":     "postgres",
    "password": "postgres"
}

# ============================================
# FONCTIONS DU PIPELINE
# ============================================
def extract(**context):
    """Extrait les données météo depuis l'API"""
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude":      5.3600,
        "longitude":    -4.0083,
        "daily":        "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "timezone":     "Africa/Abidjan",
        "forecast_days": 7
    }
    response = requests.get(url, params=params)
    response.raise_for_status()
    daily = response.json()["daily"]

    # Passer les données à la tâche suivante via XCom
    context["ti"].xcom_push(key="raw_data", value=daily)
    print(f"✅ Extract OK — {len(daily['time'])} jours récupérés")

def transform(**context):
    """Transforme les données brutes"""
    daily = context["ti"].xcom_pull(key="raw_data", task_ids="extract")

    df = pd.DataFrame({
        "date":     daily["time"],
        "temp_max": daily["temperature_2m_max"],
        "temp_min": daily["temperature_2m_min"],
        "pluie_mm": daily["precipitation_sum"],
    })
    df["amplitude"]    = df["temp_max"] - df["temp_min"]
    df["alerte_pluie"] = df["pluie_mm"] > 5.0

    # Convertir pour XCom (JSON serializable)
    records = df.to_dict(orient="records")
    context["ti"].xcom_push(key="records", value=records)
    print(f"✅ Transform OK — {len(records)} lignes, {df['alerte_pluie'].sum()} alerte(s)")

def load(**context):
    """Charge les données dans PostgreSQL"""
    records = context["ti"].xcom_pull(key="records", task_ids="transform")

    conn   = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    # Créer la table si nécessaire
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS meteo_abidjan (
            id           SERIAL PRIMARY KEY,
            date         DATE UNIQUE,
            temp_max     FLOAT,
            temp_min     FLOAT,
            pluie_mm     FLOAT,
            amplitude    FLOAT,
            alerte_pluie BOOLEAN,
            created_at   TIMESTAMP DEFAULT NOW()
        )
    """)

    rows = [
        (r["date"], r["temp_max"], r["temp_min"],
         r["pluie_mm"], r["amplitude"], r["alerte_pluie"])
        for r in records
    ]

    execute_values(cursor, """
        INSERT INTO meteo_abidjan
            (date, temp_max, temp_min, pluie_mm, amplitude, alerte_pluie)
        VALUES %s
        ON CONFLICT (date) DO UPDATE SET
            temp_max     = EXCLUDED.temp_max,
            temp_min     = EXCLUDED.temp_min,
            pluie_mm     = EXCLUDED.pluie_mm,
            amplitude    = EXCLUDED.amplitude,
            alerte_pluie = EXCLUDED.alerte_pluie
    """, rows)

    conn.commit()
    cursor.close()
    conn.close()
    print(f"✅ Load OK — {len(rows)} lignes chargées en base")

# ============================================
# DÉFINITION DU DAG
# ============================================
default_args = {
    "owner":            "timite",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="meteo_abidjan_etl",
    description="Pipeline ETL météo Abidjan — quotidien",
    default_args=default_args,
    start_date=datetime(2026, 3, 1),
    schedule_interval="0 6 * * *",  # tous les jours à 6h00
    catchup=False,
    tags=["meteo", "abidjan", "etl"]
) as dag:

    t1 = PythonOperator(task_id="extract",   python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load",      python_callable=load)

    # Ordre d'exécution
    t1 >> t2 >> t3