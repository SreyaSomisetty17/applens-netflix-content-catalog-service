"""
Content catalog and metadata management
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

app = FastAPI(title="Content Catalog Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
CONTENT_RATING_SERVICE_URL = os.getenv("CONTENT_RATING_SERVICE_URL", "http://localhost:9029")
METADATA_SERVICE_URL = os.getenv("METADATA_SERVICE_URL", "http://localhost:9015")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-content-catalog-service", "status": "healthy", "port": 9005}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-content-catalog-service",
        "status": "healthy",
        "port": 9005,
        "version": "1.0.0"
    }



@app.post("/events/sample")
def send_sample_event():
    """Send a sample event to Kafka"""
    event_type = "content.added"
    producer.send("content-events", {
        "event_type": event_type,
        "service": "applens-netflix-content-catalog-service",
        "timestamp": "2025-01-12T10:00:00Z"
    })
    logger.info(f"Published {event_type} to content-events")
    return {"status": "sent", "event_type": event_type, "topic": "content-events"}



@app.get("/api/metadata/{content_id}")
def call_metadata(content_id: str = "default"):
    """Call applens-netflix-metadata-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{METADATA_SERVICE_URL}/metadata/{content_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-metadata-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-metadata-service unavailable")


@app.get("/api/ratings/{content_id}")
def call_ratings(content_id: str = "default"):
    """Call applens-netflix-content-rating-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CONTENT_RATING_SERVICE_URL}/ratings/{content_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-content-rating-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-content-rating-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9005)
