# Local Setup Guide (Without Docker)

This guide helps you run the Event-Driven Order Processing System locally without Docker.

## Prerequisites

- **Node.js 18+**: [Download](https://nodejs.org/)
- **Java 11+**: Required for Kafka
- **MySQL 8.0**: Local installation
- **Apache Kafka**: For event streaming

---

## Step 1: Install MySQL 8.0

### Option A: MySQL Installer (Recommended)
1. Download [MySQL Installer](https://dev.mysql.com/downloads/installer/)
2. Run installer and select "MySQL Server 8.0"
3. Set root password: `rootpassword`
4. Complete installation

### Option B: Chocolatey (Windows)
```powershell
choco install mysql -y
```

### Configure MySQL
```powershell
# Start MySQL service
net start MySQL80

# Login to MySQL
mysql -u root -p

# Run these SQL commands:
CREATE DATABASE order_processing;
CREATE USER 'orderuser'@'localhost' IDENTIFIED BY 'orderpass123';
GRANT ALL PRIVILEGES ON order_processing.* TO 'orderuser'@'localhost';
FLUSH PRIVILEGES;
EXIT;

# Load the schema
mysql -u orderuser -porderpass123 order_processing < sql/init.sql
```

---

## Step 2: Install Java (for Kafka)

### Option A: Chocolatey
```powershell
choco install openjdk11 -y
```

### Option B: Manual Download
1. Download [OpenJDK 11](https://adoptium.net/)
2. Install and add to PATH

### Verify Installation
```powershell
java -version  # Should show Java 11 or higher
```

---

## Step 3: Install Apache Kafka

### Download and Extract
```powershell
# Create Kafka directory
New-Item -Path "C:\kafka" -ItemType Directory -Force

# Download Kafka 3.6.0 (compatible with our code)
# Visit: https://kafka.apache.org/downloads
# Download: kafka_2.13-3.6.0.tgz
# Extract to C:\kafka
```

### Manual Steps (if download blocked):
1. Go to https://kafka.apache.org/downloads
2. Download **kafka_2.13-3.6.0.tgz**
3. Extract to `C:\kafka\kafka_2.13-3.6.0`

---

## Step 4: Install Node.js Dependencies

```powershell
# Install dependencies for all services
cd order-service
npm install

cd ..\inventory-service
npm install

cd ..\notification-service
npm install

cd ..
```

---

## Step 5: Configure Environment Variables

Create `.env` file in the root directory:

```env
# Database Configuration
DB_HOST=localhost
DB_PORT=3306
DB_USER=orderuser
DB_PASSWORD=orderpass123
DB_NAME=order_processing

# Kafka Configuration
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=order-processing-system

# Service Ports
ORDER_SERVICE_PORT=8080
```

---

## Step 6: Start the System

### Terminal 1: Start Zookeeper
```powershell
cd C:\kafka\kafka_2.13-3.6.0
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

### Terminal 2: Start Kafka
```powershell
cd C:\kafka\kafka_2.13-3.6.0
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### Terminal 3: Create Kafka Topics
```powershell
cd C:\kafka\kafka_2.13-3.6.0

# Create order-created topic
.\bin\windows\kafka-topics.bat --create --topic order-created --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Create inventory-updated topic
.\bin\windows\kafka-topics.bat --create --topic inventory-updated --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Create order-failed topic
.\bin\windows\kafka-topics.bat --create --topic order-failed --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Create DLQ topics
.\bin\windows\kafka-topics.bat --create --topic inventory-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --create --topic notification-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Terminal 4: Start Order Service
```powershell
cd order-service
npm start
```

### Terminal 5: Start Inventory Service
```powershell
cd inventory-service
npm start
```

### Terminal 6: Start Notification Service
```powershell
cd notification-service
npm start
```

---

## Quick Start Script

We've created `start-local.ps1` to automate the startup process.

```powershell
# Run the automated setup
.\start-local.ps1
```

---

## Testing the System

### 1. Check Service Health
```powershell
curl http://localhost:8080/health
```

### 2. Create an Order
```powershell
$body = @{
    user_id = 123
    items = @(
        @{
            sku = "SKU001"
            quantity = 2
            price = 29.99
        }
    )
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/api/orders" -Method Post -Body $body -ContentType "application/json"
```

### 3. Check Order Status
```powershell
# Replace ORDER_ID with the ID from the previous response
curl http://localhost:8080/api/orders/ORDER_ID
```

### 4. View Logs
Check the terminal windows for each service to see event processing logs.

---

## Troubleshooting

### MySQL Connection Issues
- Verify MySQL is running: `Get-Service MySQL80`
- Check credentials in `.env` file
- Test connection: `mysql -u orderuser -porderpass123 order_processing`

### Kafka Connection Issues
- Verify Kafka is running on port 9092: `netstat -ano | findstr :9092`
- Check Zookeeper is running (port 2181)
- Verify topics exist: `.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092`

### Port Already in Use
```powershell
# Find process using port 8080
netstat -ano | findstr :8080

# Kill the process
taskkill /PID <PID> /F
```

### Node.js Module Errors
```powershell
# Clean install
rm -r node_modules
rm package-lock.json
npm install
```

---

## Stopping the System

Press `Ctrl+C` in each terminal window in reverse order:
1. Notification Service
2. Inventory Service
3. Order Service
4. Kafka
5. Zookeeper

---

## Architecture

The system maintains the same architecture as the Docker version:

```
┌─────────────┐
│   Client    │
└──────┬──────┘
       │ HTTP POST /api/orders
       ▼
┌─────────────────┐
│  Order Service  │ (Port 8080)
│  + Outbox       │
└────────┬────────┘
         │
    ┌────▼────┐
    │  MySQL  │ (Port 3306)
    └────┬────┘
         │
    ┌────▼────┐
    │  Kafka  │ (Port 9092)
    └────┬────┘
         │
    ┌────┴────────────────┬──────────────────┐
    ▼                     ▼                  ▼
┌────────────┐    ┌───────────────┐   ┌──────────────┐
│ Inventory  │    │ Notification  │   │    DLQ       │
│  Service   │    │   Service     │   │   Topics     │
└────────────┘    └───────────────┘   └──────────────┘
```

---

## Next Steps

- Review [API_DOCS.md](./API_DOCS.md) for API details
- Run tests: `npm test` in each service directory
- Monitor logs for event processing
- Configure production settings as needed
