"""
User Service - Handles authentication and user management
Interacts with: Order Service, Review Service, Cart Service
"""
from fastapi import FastAPI, HTTPException, Depends
from pydantic import BaseModel, EmailStr
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer, KafkaConsumer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="User Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# In-memory user store (for demo purposes)
users_db = {
    "1": {"id": "1", "name": "John Doe", "email": "john@example.com", "role": "customer"},
    "2": {"id": "2", "name": "Jane Smith", "email": "jane@example.com", "role": "customer"},
}

# Service URLs
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://localhost:8003")
CART_SERVICE_URL = os.getenv("CART_SERVICE_URL", "http://localhost:8009")
REVIEW_SERVICE_URL = os.getenv("REVIEW_SERVICE_URL", "http://localhost:8008")


class User(BaseModel):
    id: str
    name: str
    email: EmailStr
    role: str = "customer"


class UserCreate(BaseModel):
    name: str
    email: EmailStr
    role: str = "customer"


@app.get("/")
def health_check():
    return {"service": "user-service", "status": "healthy"}


@app.get("/users/{user_id}", response_model=User)
def get_user(user_id: str):
    """Get user by ID"""
    if user_id not in users_db:
        raise HTTPException(status_code=404, detail="User not found")
    return users_db[user_id]


@app.post("/users", response_model=User)
def create_user(user: UserCreate):
    """Create a new user"""
    user_id = str(len(users_db) + 1)
    new_user = {
        "id": user_id,
        "name": user.name,
        "email": user.email,
        "role": user.role
    }
    users_db[user_id] = new_user
    
    # Publish user created event to Kafka
    producer.send("user-events", {
        "event_type": "user.created",
        "user_id": user_id,
        "email": user.email
    })
    logger.info(f"User created: {user_id}")
    
    return new_user


@app.get("/users", response_model=List[User])
def list_users():
    """List all users"""
    return list(users_db.values())


@app.post("/users/{user_id}/validate")
def validate_user(user_id: str):
    """Validate user exists - called by other services"""
    if user_id not in users_db:
        raise HTTPException(status_code=404, detail="User not found")
    return {"valid": True, "user": users_db[user_id]}


@app.get("/users/{user_id}/orders")
def get_user_orders(user_id: str):
    """Get orders for a user - calls Order Service"""
    if user_id not in users_db:
        raise HTTPException(status_code=404, detail="User not found")
    
    try:
        with httpx.Client() as client:
            response = client.get(f"{ORDER_SERVICE_URL}/orders/user/{user_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling order service: {e}")
        raise HTTPException(status_code=503, detail="Order service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)

