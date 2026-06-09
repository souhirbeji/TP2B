"""
TP 2B — Pipeline Open-Meteo vers PostgreSQL

Pipeline :
extract_weather_to_file
→ validate_raw_weather
→ prepare_forecast_rows
→ load_forecast_to_postgres
→ write_pipeline_log
"""

import json
from datetime import datetime, timezone
from pathlib import Path

import requests
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


WEATHER_CONN_ID = "weather_db"

BASE_DIR = Path("/opt/airflow")
DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
PREPARED_DIR = DATA_DIR / "prepared"

RAW_FILE = RAW_DIR / "open_meteo_raw.json"
PREPARED_FILE = PREPARED_DIR / "open_meteo_prepared.json"

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

DAILY_FIELDS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "sunrise",
    "sunset",
]

AVAILABLE_CITIES = {
    "Paris": {"latitude": 48.8566, "longitude": 2.3522},
    "Lyon": {"latitude": 45.7640, "longitude": 4.8357},
    "Marseille": {"latitude": 43.2965, "longitude": 5.3698},
    "Bordeaux": {"latitude": 44.8378, "longitude": -0.5792},
    "Lille": {"latitude": 50.6292, "longitude": 3.0573},
    "Nantes": {"latitude": 47.2184, "longitude": -1.5536},
}


def create_tables_if_needed():
    hook = PostgresHook(postgres_conn_id=WEATHER_CONN_ID)

    hook.run("""
        CREATE TABLE IF NOT EXISTS open_meteo_daily_forecast (
            id SERIAL PRIMARY KEY,
            city_name VARCHAR(100) NOT NULL,
            fetch_timestamp TIMESTAMP NOT NULL,
            forecast_date DATE NOT NULL,
            temp_current_c NUMERIC,
            windspeed_current_kmh NUMERIC,
            weathercode INTEGER,
            temp_max_c NUMERIC,
            temp_min_c NUMERIC,
            precipitation_sum_mm NUMERIC,
            sunrise_local TIMESTAMP,
            sunset_local TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (city_name, forecast_date, fetch_timestamp)
        );
    """)

    hook.run("""
        CREATE TABLE IF NOT EXISTS ingestion_log (
            id SERIAL PRIMARY KEY,
            dag_id VARCHAR(100),
            run_id VARCHAR(250),
            execution_date TIMESTAMP,
            cities_ingested TEXT,
            rows_loaded INTEGER,
            status VARCHAR(50),
            duration_sec NUMERIC,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)


def extract_weather_to_file(**context):
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    cities = context["params"]["cities"]
    forecast_days = context["params"]["forecast_days"]

    raw_payload = {
        "fetch_timestamp": context["ts"],
        "forecast_days": forecast_days,
        "cities": {},
    }

    for city in cities:
        if city not in AVAILABLE_CITIES:
            raise ValueError(
                f"Ville inconnue : {city}. "
                f"Villes disponibles : {list(AVAILABLE_CITIES.keys())}"
            )

        coords = AVAILABLE_CITIES[city]

        params = {
            "latitude": coords["latitude"],
            "longitude": coords["longitude"],
            "current_weather": "true",
            "daily": ",".join(DAILY_FIELDS),
            "timezone": "Europe/Paris",
            "forecast_days": forecast_days,
        }

        response = requests.get(OPEN_METEO_URL, params=params, timeout=20)
        response.raise_for_status()

        raw_payload["cities"][city] = response.json()
        print(f"[extract] Données récupérées pour {city}")

    RAW_FILE.write_text(
        json.dumps(raw_payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    print(f"[extract] Fichier brut créé : {RAW_FILE}")
    return str(RAW_FILE)


def validate_raw_weather(**context):
    if not RAW_FILE.exists():
        raise FileNotFoundError(f"Fichier brut introuvable : {RAW_FILE}")

    raw_payload = json.loads(RAW_FILE.read_text(encoding="utf-8"))

    if "cities" not in raw_payload or not raw_payload["cities"]:
        raise ValueError("Aucune ville trouvée dans le fichier brut.")

    for city_name, city_data in raw_payload["cities"].items():
        if "daily" not in city_data:
            raise ValueError(f"Section daily manquante pour {city_name}")

        daily = city_data["daily"]

        required_fields = [
            "time",
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "sunrise",
            "sunset",
        ]

        for field in required_fields:
            if field not in daily:
                raise ValueError(f"Champ manquant pour {city_name} : {field}")

    print("[validate] Validation terminée avec succès.")


def prepare_forecast_rows(**context):
    PREPARED_DIR.mkdir(parents=True, exist_ok=True)

    raw_payload = json.loads(RAW_FILE.read_text(encoding="utf-8"))
    fetch_timestamp = raw_payload["fetch_timestamp"]

    prepared_rows = []

    for city_name, city_data in raw_payload["cities"].items():
        current = city_data.get("current_weather", {})
        daily = city_data["daily"]

        for index, forecast_date in enumerate(daily["time"]):
            prepared_rows.append({
                "city_name": city_name,
                "fetch_timestamp": fetch_timestamp,
                "forecast_date": forecast_date,
                "temp_current_c": current.get("temperature") if index == 0 else None,
                "windspeed_current_kmh": current.get("windspeed") if index == 0 else None,
                "weathercode": current.get("weathercode") if index == 0 else None,
                "temp_max_c": daily["temperature_2m_max"][index],
                "temp_min_c": daily["temperature_2m_min"][index],
                "precipitation_sum_mm": daily["precipitation_sum"][index],
                "sunrise_local": daily["sunrise"][index],
                "sunset_local": daily["sunset"][index],
            })

    if not prepared_rows:
        raise ValueError("Aucune ligne préparée.")

    PREPARED_FILE.write_text(
        json.dumps(prepared_rows, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    print(f"[transform] {len(prepared_rows)} lignes préparées.")
    print(f"[transform] Fichier préparé créé : {PREPARED_FILE}")

    context["ti"].xcom_push(key="rows_prepared", value=len(prepared_rows))


def load_forecast_to_postgres(**context):
    create_tables_if_needed()

    if not PREPARED_FILE.exists():
        raise FileNotFoundError(f"Fichier préparé introuvable : {PREPARED_FILE}")

    rows = json.loads(PREPARED_FILE.read_text(encoding="utf-8"))

    insert_sql = """
        INSERT INTO open_meteo_daily_forecast (
            city_name,
            fetch_timestamp,
            forecast_date,
            temp_current_c,
            windspeed_current_kmh,
            weathercode,
            temp_max_c,
            temp_min_c,
            precipitation_sum_mm,
            sunrise_local,
            sunset_local
        )
        VALUES (
            %(city_name)s,
            %(fetch_timestamp)s,
            %(forecast_date)s,
            %(temp_current_c)s,
            %(windspeed_current_kmh)s,
            %(weathercode)s,
            %(temp_max_c)s,
            %(temp_min_c)s,
            %(precipitation_sum_mm)s,
            %(sunrise_local)s,
            %(sunset_local)s
        )
        ON CONFLICT (city_name, forecast_date, fetch_timestamp)
        DO NOTHING;
    """

    hook = PostgresHook(postgres_conn_id=WEATHER_CONN_ID)

    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.executemany(insert_sql, rows)
    conn.commit()
    cursor.close()
    conn.close()

    context["ti"].xcom_push(key="rows_loaded", value=len(rows))

    print(f"[load] {len(rows)} lignes chargées dans PostgreSQL.")


def write_pipeline_log(**context):
    create_tables_if_needed()

    rows_loaded = context["ti"].xcom_pull(
        key="rows_loaded",
        task_ids="load_forecast_to_postgres",
    )

    cities = context["params"]["cities"]
    start_time = context["ti"].start_date
    end_time = datetime.now(timezone.utc)

    duration = None
    if start_time:
        duration = round((end_time - start_time).total_seconds(), 2)

    insert_log_sql = """
        INSERT INTO ingestion_log (
            dag_id,
            run_id,
            execution_date,
            cities_ingested,
            rows_loaded,
            status,
            duration_sec
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s);
    """

    hook = PostgresHook(postgres_conn_id=WEATHER_CONN_ID)

    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(
        insert_log_sql,
        (
            context["dag"].dag_id,
            context["run_id"],
            context["ts"],
            ", ".join(cities),
            rows_loaded or 0,
            "success",
            duration,
        ),
    )
    conn.commit()
    cursor.close()
    conn.close()

    print(
        f"[log] Exécution tracée : "
        f"{rows_loaded} lignes, villes={cities}, durée={duration}s"
    )


with DAG(
    dag_id="open_meteo_postgres_pipeline",
    description="Pipeline Open-Meteo vers PostgreSQL avec transformation et log",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["tp2b", "airflow", "open-meteo", "postgres"],
    params={
        "cities": Param(
            default=["Paris", "Lyon", "Marseille"],
            type="array",
            description="Liste des villes à ingérer",
        ),
        "forecast_days": Param(
            default=2,
            type="integer",
            minimum=1,
            maximum=7,
            description="Nombre de jours de prévision",
        ),
    },
) as dag:

    extract = PythonOperator(
        task_id="extract_weather_to_file",
        python_callable=extract_weather_to_file,
    )

    validate = PythonOperator(
        task_id="validate_raw_weather",
        python_callable=validate_raw_weather,
    )

    transform = PythonOperator(
        task_id="prepare_forecast_rows",
        python_callable=prepare_forecast_rows,
    )

    load = PythonOperator(
        task_id="load_forecast_to_postgres",
        python_callable=load_forecast_to_postgres,
    )

    log = PythonOperator(
        task_id="write_pipeline_log",
        python_callable=write_pipeline_log,
    )

    extract >> validate >> transform >> load >> log