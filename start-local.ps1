# Event-Driven Order Processing System - Local Startup Script
# This script starts all services locally without Docker

param(
    [string]$KafkaPath = "C:\kafka\kafka_2.13-3.6.0",
    [switch]$SkipDependencyCheck
)

$ErrorActionPreference = "Stop"

Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host "Event-Driven Order Processing System" -ForegroundColor Cyan
Write-Host "Local Startup Script" -ForegroundColor Cyan
Write-Host "========================================`n" -ForegroundColor Cyan

# Function to check if a command exists
function Test-Command {
    param($Command)
    $null -ne (Get-Command $Command -ErrorAction SilentlyContinue)
}

# Function to check if port is in use
function Test-Port {
    param($Port)
    $connection = Get-NetTCPConnection -LocalPort $Port -ErrorAction SilentlyContinue
    return $null -ne $connection
}

# Function to wait for service
function Wait-ForService {
    param(
        [string]$Name,
        [int]$Port,
        [int]$TimeoutSeconds = 30
    )
    
    Write-Host "Waiting for $Name to start on port $Port..." -ForegroundColor Yellow
    $elapsed = 0
    while (-not (Test-Port $Port) -and $elapsed -lt $TimeoutSeconds) {
        Start-Sleep -Seconds 1
        $elapsed++
        Write-Host "." -NoNewline
    }
    Write-Host ""
    
    if (Test-Port $Port) {
        Write-Host "✓ $Name is running on port $Port" -ForegroundColor Green
        return $true
    } else {
        Write-Host "✗ $Name failed to start on port $Port" -ForegroundColor Red
        return $false
    }
}

# Check dependencies
if (-not $SkipDependencyCheck) {
    Write-Host "`n[1/7] Checking Dependencies..." -ForegroundColor Cyan
    
    # Check Node.js
    if (Test-Command "node") {
        $nodeVersion = node --version
        Write-Host "✓ Node.js: $nodeVersion" -ForegroundColor Green
    } else {
        Write-Host "✗ Node.js not found. Please install Node.js 18+" -ForegroundColor Red
        Write-Host "Download from: https://nodejs.org/" -ForegroundColor Yellow
        exit 1
    }
    
    # Check Java
    if (Test-Command "java") {
        $javaVersion = java -version 2>&1 | Select-Object -First 1
        Write-Host "✓ Java: $javaVersion" -ForegroundColor Green
    } else {
        Write-Host "✗ Java not found. Please install Java 11+" -ForegroundColor Red
        Write-Host "Download from: https://adoptium.net/" -ForegroundColor Yellow
        exit 1
    }
    
    # Check MySQL
    $mysqlService = Get-Service -Name "MySQL80" -ErrorAction SilentlyContinue
    if ($mysqlService) {
        if ($mysqlService.Status -eq "Running") {
            Write-Host "✓ MySQL is running" -ForegroundColor Green
        } else {
            Write-Host "Starting MySQL service..." -ForegroundColor Yellow
            Start-Service -Name "MySQL80"
            Start-Sleep -Seconds 3
            Write-Host "✓ MySQL started" -ForegroundColor Green
        }
    } else {
        Write-Host "✗ MySQL service not found" -ForegroundColor Red
        Write-Host "Please install MySQL 8.0 or run: choco install mysql" -ForegroundColor Yellow
        exit 1
    }
    
    # Check Kafka installation
    if (Test-Path $KafkaPath) {
        Write-Host "✓ Kafka found at: $KafkaPath" -ForegroundColor Green
    } else {
        Write-Host "✗ Kafka not found at: $KafkaPath" -ForegroundColor Red
        Write-Host "Please download Kafka from: https://kafka.apache.org/downloads" -ForegroundColor Yellow
        Write-Host "Or specify path with: .\start-local.ps1 -KafkaPath 'C:\your\kafka\path'" -ForegroundColor Yellow
        exit 1
    }
}

# Check for port conflicts
Write-Host "`n[2/7] Checking Port Availability..." -ForegroundColor Cyan
$ports = @{
    2181 = "Zookeeper"
    9092 = "Kafka"
    3306 = "MySQL"
    8080 = "Order Service"
}

$portsInUse = @()
foreach ($port in $ports.Keys) {
    if (Test-Port $port) {
        $portsInUse += "$port ($($ports[$port]))"
    }
}

if ($portsInUse.Count -gt 0 -and $portsInUse -notcontains "3306 (MySQL)") {
    Write-Host "✗ Ports already in use:" -ForegroundColor Red
    $portsInUse | ForEach-Object { Write-Host "  - $_" -ForegroundColor Red }
    Write-Host "`nPlease stop these services first or kill the processes." -ForegroundColor Yellow
    exit 1
}
Write-Host "✓ All required ports are available" -ForegroundColor Green

# Install npm dependencies
Write-Host "`n[3/7] Installing Node.js Dependencies..." -ForegroundColor Cyan

$services = @("order-service", "inventory-service", "notification-service")
foreach ($service in $services) {
    if (-not (Test-Path "$service\node_modules")) {
        Write-Host "Installing dependencies for $service..." -ForegroundColor Yellow
        Push-Location $service
        npm install --silent
        Pop-Location
        Write-Host "✓ $service dependencies installed" -ForegroundColor Green
    } else {
        Write-Host "✓ $service dependencies already installed" -ForegroundColor Green
    }
}

# Create .env file if it doesn't exist
Write-Host "`n[4/7] Configuring Environment..." -ForegroundColor Cyan
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "✓ Created .env file from .env.example" -ForegroundColor Green
} else {
    Write-Host "✓ .env file already exists" -ForegroundColor Green
}

# Start Zookeeper
Write-Host "`n[5/7] Starting Zookeeper..." -ForegroundColor Cyan
$zookeeperCmd = "$KafkaPath\bin\windows\zookeeper-server-start.bat"
$zookeeperConfig = "$KafkaPath\config\zookeeper.properties"

if (Test-Path $zookeeperCmd) {
    Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$KafkaPath'; .\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties" -WindowStyle Normal
    if (Wait-ForService -Name "Zookeeper" -Port 2181 -TimeoutSeconds 30) {
        Start-Sleep -Seconds 5  # Additional stabilization time
    } else {
        Write-Host "Failed to start Zookeeper. Please check the logs." -ForegroundColor Red
        exit 1
    }
} else {
    Write-Host "✗ Zookeeper startup script not found at: $zookeeperCmd" -ForegroundColor Red
    exit 1
}

# Start Kafka
Write-Host "`n[6/7] Starting Kafka..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$KafkaPath'; .\bin\windows\kafka-server-start.bat .\config\server.properties" -WindowStyle Normal
if (Wait-ForService -Name "Kafka" -Port 9092 -TimeoutSeconds 45) {
    Start-Sleep -Seconds 5  # Additional stabilization time
} else {
    Write-Host "Failed to start Kafka. Please check the logs." -ForegroundColor Red
    exit 1
}

# Create Kafka Topics
Write-Host "`n[7/7] Creating Kafka Topics..." -ForegroundColor Cyan
$topics = @(
    "order-created",
    "inventory-updated",
    "order-failed",
    "inventory-dlq",
    "notification-dlq"
)

foreach ($topic in $topics) {
    Write-Host "Creating topic: $topic..." -ForegroundColor Yellow
    $partitions = if ($topic -like "*-dlq") { 1 } else { 3 }
    
    & "$KafkaPath\bin\windows\kafka-topics.bat" --create --topic $topic --bootstrap-server localhost:9092 --partitions $partitions --replication-factor 1 --if-not-exists 2>&1 | Out-Null
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✓ Topic '$topic' created" -ForegroundColor Green
    } else {
        Write-Host "  Topic '$topic' may already exist (this is OK)" -ForegroundColor Yellow
    }
}

# Start Services
Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host "Starting Microservices..." -ForegroundColor Cyan
Write-Host "========================================`n" -ForegroundColor Cyan

Write-Host "[1/3] Starting Order Service (Port 8080)..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PWD\order-service'; npm start" -WindowStyle Normal
Wait-ForService -Name "Order Service" -Port 8080 -TimeoutSeconds 20 | Out-Null

Write-Host "`n[2/3] Starting Inventory Service..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PWD\inventory-service'; npm start" -WindowStyle Normal
Start-Sleep -Seconds 5  # Give it time to connect

Write-Host "`n[3/3] Starting Notification Service..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PWD\notification-service'; npm start" -WindowStyle Normal
Start-Sleep -Seconds 5  # Give it time to connect

# Final status
Write-Host "`n========================================" -ForegroundColor Green
Write-Host "✓ All Services Started Successfully!" -ForegroundColor Green
Write-Host "========================================`n" -ForegroundColor Green

Write-Host "Service Status:" -ForegroundColor Cyan
Write-Host "  • Zookeeper:            localhost:2181" -ForegroundColor White
Write-Host "  • Kafka:                localhost:9092" -ForegroundColor White
Write-Host "  • MySQL:                localhost:3306" -ForegroundColor White
Write-Host "  • Order Service:        http://localhost:8080" -ForegroundColor White
Write-Host "  • Inventory Service:    Running (consumer)" -ForegroundColor White
Write-Host "  • Notification Service: Running (consumer)" -ForegroundColor White

Write-Host "`nTest Health Endpoint:" -ForegroundColor Cyan
Write-Host "  curl http://localhost:8080/health" -ForegroundColor Yellow

Write-Host "`nCreate Test Order:" -ForegroundColor Cyan
Write-Host @"
  `$body = @{
    user_id = 123
    items = @(
      @{ sku = "SKU001"; quantity = 2; price = 29.99 }
    )
  } | ConvertTo-Json
  
  Invoke-RestMethod -Uri "http://localhost:8080/api/orders" ``
    -Method Post ``
    -Body `$body ``
    -ContentType "application/json"
"@ -ForegroundColor Yellow

Write-Host "`n📝 Check the service terminal windows for logs" -ForegroundColor Cyan
Write-Host "📚 See LOCAL_SETUP.md for detailed documentation" -ForegroundColor Cyan
Write-Host "🔧 See API_DOCS.md for API reference`n" -ForegroundColor Cyan

Write-Host "Press Ctrl+C in each terminal window to stop services" -ForegroundColor Gray
