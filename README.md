# Weather ETL 

This is an educational Airflow with Docker application developed with Google's Gemini that fetches live weather data for the cities of Tokyo, New York, London and Mexico City from the open-meteo API, it then processes the response and after that it gets loaded into a PostgreSQL database. In addition, a simple web application built using Vanilla HTML, CSS & JS for the frontend and Python/FastAPI for the backend is present to visualize the most recent observation of data for each city.


# Requirements
* Have Docker installed on your device.

# How to set up
<ol>
<li>Clone this repository</li>
<li>Set up the following environment variables inside a .env file</li>
            
            # Airflow UID (On Linux, run 'id -u' and put the value here. On Mac/Win use 50000)
            AIRFLOW_UID
            
            # Database Credentials
            POSTGRES_USER
            POSTGRES_PASSWORD
            POSTGRES_DB_METADATA
            POSTGRES_DB_TARGET

            # Airflow UI Credentials
            AIRFLOW_USERNAME
            AIRFLOW_PASSWORD

            # Security (Generate a key using 'openssl rand -base64 32')
            AIRFLOW_FERNET_KEY

            # API Settings
            API_PORT
            DATABASE_URL=postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/${POSTGRES_DB_TARGET}
    
<li>Execute docker compose up airflow-init</li>
<li>Execute docker compose up -d</li>
</ol>