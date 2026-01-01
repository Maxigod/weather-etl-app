import os
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
import psycopg2
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel
from typing import List
from datetime import datetime

app = FastAPI(title="Weather ETL Visualization API")

# Enable CORS so our frontend can talk to the API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Get Database URL from environment variables
DATABASE_URL = os.getenv("DATABASE_URL")

def get_db_connection():
    try:
        conn = psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)
        return conn
    except Exception as e:
        print(f"Error connecting to database: {e}")
        return None

@app.get("/api/weather")
async def get_weather():
    """Fetches the latest weather metrics for all cities."""
    conn = get_db_connection()
    if not conn:
        raise HTTPException(status_code=500, detail="Database connection failed")
    
    try:
        cur = conn.cursor()
        # Fetch the most recent entry for each city
        query = """
            SELECT DISTINCT ON (city_name) 
                city_id, city_name, weather_code, temp_celsius, humidity, wind_speed, observation_time
            FROM weather_metrics
            ORDER BY city_name, observation_time DESC;
        """
        cur.execute(query)
        results = cur.fetchall()
        cur.close()
        conn.close()
        return results
    except Exception as e:
        if conn:
            conn.close()
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/health")
async def health_check():
    return {"status": "online", "database": "connected" if get_db_connection() else "disconnected"}

# Serve static files from the /static directory (Step 8)
# This allows us to access the frontend at http://localhost:8000/static/index.html
app.mount("/static", StaticFiles(directory="static"), name="static")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)