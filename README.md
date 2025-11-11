# User Service

Microservice for user authentication and management in the e-commerce platform.

## Features
- User registration and management
- User validation for other services
- Integration with Order Service, Cart Service, and Review Service
- Publishes user events to Kafka

## Endpoints
- `GET /` - Health check
- `GET /users/{user_id}` - Get user by ID
- `POST /users` - Create new user
- `GET /users` - List all users
- `POST /users/{user_id}/validate` - Validate user exists
- `GET /users/{user_id}/orders` - Get user's orders (calls Order Service)

## Environment Variables
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka broker address (default: localhost:9092)
- `ORDER_SERVICE_URL` - Order service URL (default: http://localhost:8003)
- `CART_SERVICE_URL` - Cart service URL (default: http://localhost:8009)
- `REVIEW_SERVICE_URL` - Review service URL (default: http://localhost:8008)

## Running
```bash
pip install -r requirements.txt
python app.py
```

Service runs on port 8001

