import json
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task, task_group
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import pandas as pd

# Configuration - Open-Meteo doesn't need an API Key!
BASE_URL = "https://api.open-meteo.com/v1/forecast"

# City coordinates for Open-Meteo
CITY_COORDS = {
    "London": {"lat": 51.5074, "lon": -0.1278},
    "New York": {"lat": 40.7128, "lon": -74.0060},
    "Tokyo": {"lat": 35.6895, "lon": 139.6917},
    "Mexico City": {"lat": 19.4326, "lon": -99.1332}
}

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    dag_id='weather_complex_etl_v1',
    default_args=default_args,
    description='A multi-city weather ETL demonstrating Airflow concepts',
    schedule_interval=timedelta(hours=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['learning', 'etl', 'parallelism']
)
def weather_etl_pipeline():

    # 1. SETUP TASK: Create tables if they don't exist
    create_tables = PostgresOperator(
        task_id='create_infrastructure',
        postgres_conn_id='weather_dwh_conn',
        sql="""
            CREATE TABLE IF NOT EXISTS raw_weather_data (
                id SERIAL PRIMARY KEY,
                city_name VARCHAR(100),
                raw_content JSONB,
                ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS weather_metrics (
                city_id VARCHAR(100), -- Open-Meteo uses Lat/Lon, so we use Name as ID here
                city_name VARCHAR(100),
                weather_code INTEGER,
                temp_celsius DECIMAL(5, 2),
                humidity INTEGER,
                wind_speed DECIMAL(5, 2),
                observation_time TIMESTAMP,
                inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (city_name, observation_time)
            );
        """
    )

    # 2. EXTRACTION GROUP (Parallelism & TaskGroups)
    @task_group(group_id='extract_weather_data')
    def extraction_phase():
        
        @task(task_id='fetch_city_weather')
        def fetch_weather(city: str):
            """Fetches weather for a city using Open-Meteo and saves to raw table."""
            coords = CITY_COORDS[city]
            params = {
                'latitude': coords['lat'],
                'longitude': coords['lon'],
                'current': ['temperature_2m', 'relative_humidity_2m', 'wind_speed_10m', 'weather_code'],
                'timezone': 'auto'
            }
            
            response = requests.get(BASE_URL, params=params)
            
            if response.status_code != 200:
                logging.error(f"Failed to fetch data for {city}. Status: {response.status_code}")
                raise Exception(f"API Error for {city}: {response.text}")
            
            data = response.json()
            
            # --- SAVE TO RAW TABLE ---
            pg_hook = PostgresHook(postgres_conn_id='weather_dwh_conn')
            conn = pg_hook.get_conn()
            cursor = conn.cursor()
            
            cursor.execute(
                "INSERT INTO raw_weather_data (city_name, raw_content) VALUES (%s, %s) RETURNING id",
                (city, json.dumps(data))
            )
            raw_id = cursor.fetchone()[0]
            conn.commit()
            
            return {"raw_id": raw_id, "city": city, "data": data}

        return [fetch_weather(city) for city in CITY_COORDS.keys()]

    # 3. TRANSFORMATION & LOADING
    @task
    def process_and_load(extracted_results):
        """Clean, flatten, and UPSERT data into the final metrics table."""
        pg_hook = PostgresHook(postgres_conn_id='weather_dwh_conn')
        
        for entry in extracted_results:
            city = entry['city']
            data = entry['data']
            current = data['current']
            
            # Open-Meteo response structure is slightly different
            cleaned_data = {
                'city_id': f"{data['latitude']}_{data['longitude']}",
                'city_name': city,
                'weather_code': current['weather_code'],
                'temp_celsius': current['temperature_2m'],
                'humidity': current['relative_humidity_2m'],
                'wind_speed': current['wind_speed_10m'],
                'obs_time': current['time'] # Open-Meteo returns ISO strings
            }
            
            upsert_query = """
                INSERT INTO weather_metrics 
                (city_id, city_name, weather_code, temp_celsius, humidity, wind_speed, observation_time)
                VALUES (%(city_id)s, %(city_name)s, %(weather_code)s, %(temp_celsius)s, %(humidity)s, %(wind_speed)s, %(obs_time)s)
                ON CONFLICT (city_name, observation_time) 
                DO UPDATE SET 
                    temp_celsius = EXCLUDED.temp_celsius,
                    humidity = EXCLUDED.humidity;
            """
            pg_hook.run(upsert_query, parameters=cleaned_data)
            logging.info(f"Successfully processed and loaded {city}")

    # Define Dependencies
    init_db = create_tables
    raw_data = extraction_phase()
    
    init_db >> raw_data >> process_and_load(raw_data)

weather_dag = weather_etl_pipeline()