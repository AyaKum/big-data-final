from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import psycopg2

OPENSKY_URL = "https://opensky-network.org/api/states/all"

def ingest_opensky():
    # 1) Fetch
    resp = requests.get(OPENSKY_URL, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    # 2) Connect Postgres
    conn = psycopg2.connect(
        host="postgres",
        dbname="airflow",
        user="airflow",
        password="airflow",
        port=5432,
    )
    cur = conn.cursor()

    # 3) Create schemas/tables
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS raw;

        CREATE TABLE IF NOT EXISTS raw.aircraft (
            icao24 TEXT PRIMARY KEY,
            origin_country TEXT
        );

        CREATE TABLE IF NOT EXISTS raw.state_vectors (
            icao24 TEXT,
            callsign TEXT,
            longitude DOUBLE PRECISION,
            latitude DOUBLE PRECISION,
            baro_altitude DOUBLE PRECISION,
            velocity DOUBLE PRECISION,
            time_position BIGINT,
            last_contact BIGINT,
            ingestion_time BIGINT,
            PRIMARY KEY (icao24, last_contact)
        );
    """)

    # 4) Idempotent full reload
    cur.execute("TRUNCATE TABLE raw.state_vectors;")
    cur.execute("TRUNCATE TABLE raw.aircraft;")

    ingestion_time = payload.get("time")
    states = payload.get("states") or []

    # 5) Load
    for s in states:
        # OpenSky "states" format is fixed order list
        icao24 = s[0]
        callsign = (s[1] or "").strip()
        origin_country = s[2]
        time_position = s[3]
        last_contact = s[4]
        longitude = s[5]
        latitude = s[6]
        baro_altitude = s[7]
        velocity = s[9]

        if not icao24 or last_contact is None:
            continue

        cur.execute("""
            INSERT INTO raw.aircraft (icao24, origin_country)
            VALUES (%s, %s)
            ON CONFLICT (icao24) DO UPDATE SET origin_country = EXCLUDED.origin_country
        """, (icao24, origin_country))

        cur.execute("""
            INSERT INTO raw.state_vectors (
                icao24, callsign, longitude, latitude, baro_altitude, velocity,
                time_position, last_contact, ingestion_time
            )
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (icao24, last_contact) DO NOTHING
        """, (
            icao24, callsign, longitude, latitude, baro_altitude, velocity,
            time_position, last_contact, ingestion_time
        ))

    conn.commit()
    cur.close()
    conn.close()

with DAG(
    dag_id="opensky_ingestion",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:
    PythonOperator(
        task_id="fetch_and_load_to_raw",
        python_callable=ingest_opensky,
    )
