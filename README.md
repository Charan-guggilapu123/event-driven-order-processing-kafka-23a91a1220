# Event-Driven Order Processing System with Apache Kafka

A resilient and scalable event-driven order processing system built with Node.js, Express.js, Apache Kafka, and MySQL. This system demonstrates core Event-Driven Architecture (EDA) principles including the Transactional Outbox pattern, idempotent consumers, Dead-Letter Queues (DLQs), and eventual consistency.

## 📋 Table of Contents

- [Architecture Overview](#architecture-overview)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Running Tests](#running-tests)
- [API Documentation](#api-documentation)
- [System Architecture](#system-architecture)
- [Event Flow](#event-flow)
- [Troubleshooting](#troubleshooting)

## 🏗 Architecture Overview

The system consists of three independently deployable microservices:

1. **Order Service** - REST API that accepts order creation requests and publishes events
2. **Inventory Service** - Consumes order events, manages inventory, and updates order status
3. **Notification Service** - Consumes various events and sends notifications

All services communicate asynchronously via Apache Kafka, ensuring loose coupling and high availability.

```
┌─────────────┐       ┌──────────────┐       ┌───────────────────┐
│   Client    │──────▶│Order Service │──────▶│  Kafka (Outbox)   │
└─────────────┘       │   (REST API) │       └───────────────────┘
                      └──────────────┘                │
                              │                       │
                              ▼                       ▼
                      ┌──────────────┐       ┌───────────────────┐
                      │    MySQL     │       │ Inventory Service │
                      └──────────────┘       │   (Consumer)      │
                              ▲               └───────────────────┘
                              │                       │
                              └───────────────────────┘
                                              │
                                              ▼
                                      ┌───────────────────┐
                                      │Notification Service│
                                      │   (Consumer)       │
                                      └───────────────────┘
```

## ✨ Features

### Core Patterns Implemented

- ✅ **Transactional Outbox Pattern** - Ensures atomicity between database writes and event publishing
- ✅ **Idempotent Consumers** - Prevents duplicate processing of messages
- ✅ **Dead-Letter Queues (DLQ)** - Handles unprocessable messages gracefully
- ✅ **Retry with Exponential Backoff** - Resilient error handling for transient failures
- ✅ **Event-Driven Architecture** - Fully asynchronous inter-service communication
- ✅ **Consumer Groups** - Independent, distributed processing across services
- ✅ **Structured Logging** - JSON logging for improved observability

### Technical Features

- RESTful API with input validation
- MySQL database with connection pooling
- Kafka producer and consumer implementation
- Docker Compose orchestration
- Automated database seeding
- Health check endpoints
- Graceful shutdown handling
- Unit and integration tests

## 📦 Prerequisites

- **Docker** (v20.10+) and **Docker Compose** (v2.0+)
- **Node.js** (v18+) - Only if running tests locally
- At least **4GB RAM** available for Docker
- Ports **8080**, **3306**, **9092**, **2181** must be available

## 🚀 Quick Start

You can run this system in two ways:
- **Option A**: Using Docker Compose (recommended)
- **Option B**: Local installation without Docker

### Option A: Docker Compose (Recommended)

#### 1. Clone the Repository

```bash
git clone <repository-url>
cd event-driven-order-processing-kafka-23a91a1220
```

#### 2. Configure Environment Variables

```bash
cp .env.example .env
```

The default values in `.env.example` are suitable for local development. Modify if needed.

#### 3. Start All Services

```bash
docker-compose up --build
```

### Option B: Local Installation (Without Docker)

If you experience Docker registry connectivity issues (corporate proxy, antivirus SSL scanning, etc.), you can run the system locally.

#### 1. Quick Setup

```powershell
# Run the automated setup script
.\start-local.ps1
```

#### 2. Manual Setup

See [LOCAL_SETUP.md](./LOCAL_SETUP.md) for detailed instructions on:
- Installing MySQL 8.0
- Installing Java 11+ and Apache Kafka
- Configuring the database
- Setting up and starting all services

The local setup provides the same functionality as Docker but runs directly on your machine.

This command will:
- Start Zookeeper and Kafka
- Start MySQL and automatically create tables with seed data
- Build and start Order Service (port 8080)
- Build and start Inventory Service
- Build and start Notification Service

**Wait for all health checks to pass** (approximately 30-60 seconds).

### 4. Verify Services are Running

```bash
# Check health of Order Service
curl http://localhost:8080/health

# View logs
docker-compose logs -f order-service
docker-compose logs -f inventory-service
docker-compose logs -f notification-service
```

### 5. Create an Order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "123e4567-e89b-12d3-a456-426614174000",
    "items": [
      {
        "sku": "LAPTOP-001",
        "quantity": 2
      }
    ]
  }'
```

**Expected Response:**
```json
{
  "order_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "PENDING"
}
```

### 6. Check Order Status

```bash
curl http://localhost:8080/api/orders/{order_id}
```

**Expected Response:**
```json
{
  "order_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "PROCESSING",
  "items": [
    {
      "sku": "LAPTOP-001",
      "quantity": 2
    }
  ],
  "created_at": "2026-03-09T10:30:00.000Z",
  "updated_at": "2026-03-09T10:30:02.000Z"
}
```

### 7. Stop All Services

```bash
docker-compose down
```

To remove volumes (database data):
```bash
docker-compose down -v
```

## 🧪 Running Tests

### Run All Tests

```bash
# For Order Service
cd order-service
npm install
npm test

# For Inventory Service
cd ../inventory-service
npm install
npm test

# For Notification Service
cd ../notification-service
npm install
npm test
```

### Run Tests with Coverage

```bash
npm test -- --coverage
```

## 📚 API Documentation

See [API_DOCS.md](./API_DOCS.md) for detailed API documentation including:
- Complete endpoint specifications
- Request/response examples
- Error codes
- Event schemas

## 🔧 System Architecture

### Order Service

**Technology:** Node.js + Express.js

**Responsibilities:**
- Accept order creation requests via REST API
- Validate incoming requests
- Store orders in MySQL database
- Implement Transactional Outbox pattern
- Run background worker to publish events to Kafka

**Key Components:**
- `src/api/orders.js` - REST API endpoints
- `src/database.js` - Database operations with transactional outbox
- `src/kafkaProducer.js` - Kafka event publishing
- `src/outboxProcessor.js` - Background worker for outbox polling

### Inventory Service

**Technology:** Node.js

**Responsibilities:**
- Consume `OrderCreated` events from Kafka
- Check inventory availability
- Deduct stock if available
- Update order status in database
- Publish `InventoryUpdated` or `OrderFailed` events
- Implement idempotent processing
- Handle errors with retry and DLQ

**Key Components:**
- `src/kafkaConsumer.js` - Kafka consumer with retry logic
- `src/inventoryLogic.js` - Business logic for inventory management
- `src/database.js` - Database operations with idempotency tracking

### Notification Service

**Technology:** Node.js

**Responsibilities:**
- Consume events from multiple topics (`OrderCreated`, `InventoryUpdated`, `OrderFailed`)
- Log notifications (simulates sending emails/SMS)
- Implement idempotent processing
- Handle errors with retry and DLQ

**Key Components:**
- `src/kafkaConsumer.js` - Multi-topic Kafka consumer
- `src/database.js` - Idempotency tracking

## 📊 Event Flow

### Successful Order Flow

1. **Client** sends POST request to `/api/orders`
2. **Order Service** validates request and creates order in database
3. **Order Service** writes `OrderCreated` event to outbox table (same transaction)
4. **Outbox Processor** polls outbox table and publishes event to Kafka
5. **Inventory Service** consumes `OrderCreated` event
6. **Inventory Service** checks stock and deducts inventory
7. **Inventory Service** updates order status to `PROCESSING`
8. **Inventory Service** publishes `InventoryUpdated` event
9. **Notification Service** consumes `OrderCreated` and `InventoryUpdated` events
10. **Notification Service** logs notifications for user

### Failed Order Flow (Insufficient Stock)

1-5. Same as successful flow
6. **Inventory Service** detects insufficient stock
7. **Inventory Service** updates order status to `FAILED`
8. **Inventory Service** publishes `OrderFailed` event
9. **Notification Service** consumes `OrderFailed` event
10. **Notification Service** logs failure notification

## 🗄 Database Schema

### `orders` Table
- `id` (VARCHAR, PK) - Order ID
- `user_id` (VARCHAR) - User who placed the order
- `items` (JSON) - Array of order items
- `status` (ENUM) - Order status: PENDING, PROCESSING, COMPLETED, FAILED
- `created_at`, `updated_at` (TIMESTAMP)

### `outbox_events` Table
- `id` (VARCHAR, PK) - Event ID
- `aggregate_type` (VARCHAR) - Type of aggregate (Order, Inventory, etc.)
- `aggregate_id` (VARCHAR) - ID of the aggregate
- `event_type` (VARCHAR) - Type of event (OrderCreated, etc.)
- `payload` (JSON) - Event data
- `processed` (BOOLEAN) - Whether event has been published
- `created_at`, `processed_at` (TIMESTAMP)

### `inventory` Table
- `sku` (VARCHAR, PK) - Product SKU
- `name` (VARCHAR) - Product name
- `stock` (INT) - Available stock quantity
- `last_updated_at` (TIMESTAMP)

### `processed_events` Table
- `consumer_id` (VARCHAR, PK) - Service name
- `event_id` (VARCHAR, PK) - Event ID
- `processed_at` (TIMESTAMP)

## 📝 Kafka Topics

- `order-created` - Published when new orders are created
- `inventory-updated` - Published when inventory is successfully deducted
- `order-failed` - Published when order processing fails
- `inventory-dlq` - Dead-letter queue for Inventory Service
- `notification-dlq` - Dead-letter queue for Notification Service

## 🔍 Monitoring and Logging

All services implement structured JSON logging. View logs:

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f order-service
docker-compose logs -f inventory-service
docker-compose logs -f notification-service

# Follow new logs only
docker-compose logs -f --tail=50 order-service
```

**Log Levels:**
- `info` - Normal operations
- `warn` - Warnings (e.g., messages sent to DLQ)
- `error` - Errors that prevented processing

## 🐛 Troubleshooting

### Services Won't Start

**Problem:** Docker containers exit immediately or fail health checks

**Solutions:**
```bash
# Check logs for specific service
docker-compose logs order-service

# Ensure ports are available
# Windows PowerShell:
netstat -ano | findstr "8080"
netstat -ano | findstr "3306"
netstat -ano | findstr "9092"

# Restart with clean slate
docker-compose down -v
docker-compose up --build
```

### Kafka Connection Issues

**Problem:** Services can't connect to Kafka

**Solution:**
```bash
# Wait for Kafka to be fully ready (can take 30-60 seconds)
docker-compose logs kafka

# Look for: "Kafka Server started"
```

### Database Connection Issues

**Problem:** Can't connect to MySQL

**Solutions:**
```bash
# Check MySQL is healthy
docker-compose ps

# Connect to MySQL directly to verify
docker exec -it mysql mysql -u orderuser -porderpass orderdb

# View inventory data
SELECT * FROM inventory;
```

### Events Not Processing

**Problem:** Orders stuck in PENDING status

**Solutions:**
```bash
# Check if consumers are running
docker-compose ps

# Check consumer logs for errors
docker-compose logs inventory-service
docker-compose logs notification-service

# Check outbox table
docker exec -it mysql mysql -u orderuser -porderpass -e "SELECT * FROM orderdb.outbox_events LIMIT 10;"

# Check processed events
docker exec -it mysql mysql -u orderuser -porderpass -e "SELECT * FROM orderdb.processed_events LIMIT 10;"
```

### Order Returns 500 Error

**Problem:** POST /api/orders returns 500 Internal Server Error

**Solutions:**
```bash
# Check Order Service logs
docker-compose logs order-service

# Verify MySQL connection
docker-compose logs mysql

# Check database schema
docker exec -it mysql mysql -u orderuser -porderpass -e "SHOW TABLES FROM orderdb;"
```

## 🔐 Environment Variables

See `.env.example` for all configurable variables:

```bash
# MySQL Configuration
MYSQL_ROOT_PASSWORD=rootpassword
MYSQL_DATABASE=orderdb
MYSQL_USER=orderuser
MYSQL_PASSWORD=orderpass

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# Service Ports
ORDER_SERVICE_PORT=8080
```

## 📖 Additional Resources

- [Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Event-Driven Architecture](https://martinfowler.com/articles/201701-event-driven.html)
- [Idempotent Consumers](https://microservices.io/patterns/communication-style/idempotent-consumer.html)

## 📄 License

This project is licensed under the ISC License.

## 👥 Contributing

This is an educational project for learning Event-Driven Architecture patterns. Feel free to experiment and modify for learning purposes.