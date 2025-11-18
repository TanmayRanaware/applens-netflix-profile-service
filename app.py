"""
User profile management (multiple profiles per account)
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Profile Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
PARENTAL_CONTROL_SERVICE_URL = os.getenv("PARENTAL_CONTROL_SERVICE_URL", "http://localhost:9030")
USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://localhost:9001")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-profile-service", "status": "healthy", "port": 9003}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-profile-service",
        "status": "healthy",
        "port": 9003,
        "version": "1.0.0"
    }



@app.get("/api/user/{user_id}s")
def call_users(user_id: str = "default"):
    """Call applens-netflix-user-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{USER_SERVICE_URL}/users/{user_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-user-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-user-service unavailable")


@app.get("/api/user/{user_id}")
def call_user(user_id: str = "default"):
    """Call applens-netflix-parental-control-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{PARENTAL_CONTROL_SERVICE_URL}/controls/user/{user_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-parental-control-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-parental-control-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9003)
