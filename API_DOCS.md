# API Documentation

## Base URL

```
http://localhost:8080
```

## Table of Contents

- [Order Service API](#order-service-api)
  - [Create Order](#create-order)
  - [Get Order](#get-order)
  - [Health Check](#health-check)
- [Event Schemas](#event-schemas)
- [Error Codes](#error-codes)

---

## Order Service API

### Create Order

Create a new order and trigger the event-driven processing flow.

**Endpoint:** `POST /api/orders`

**Request Headers:**
```
Content-Type: application/json
```

**Request Body:**
```json
{
  "user_id": "string (UUID)",
  "items": [
    {
      "sku": "string",
      "quantity": "integer (min: 1)"
    }
  ]
}
```

**Validation Rules:**
- `user_id`: Must be a valid UUID (e.g., `123e4567-e89b-12d3-a456-426614174000`)
- `items`: Must be a non-empty array
- `items[].sku`: Required, non-empty string
- `items[].quantity`: Required, integer >= 1

**Success Response:**

**Code:** `202 Accepted`

```json
{
  "order_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "PENDING"
}
```

**Error Responses:**

**Code:** `400 Bad Request`

```json
{
  "error": "Bad Request",
  "message": "\"user_id\" must be a valid GUID"
}
```

**Code:** `500 Internal Server Error`

```json
{
  "error": "Internal Server Error",
  "message": "Failed to process order"
}
```

**Example Request:**

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "123e4567-e89b-12d3-a456-426614174000",
    "items": [
      {
        "sku": "LAPTOP-001",
        "quantity": 2
      },
      {
        "sku": "MOUSE-001",
        "quantity": 1
      }
    ]
  }'
```

**Example Response:**

```json
{
  "order_id": "7d8f9e10-1234-5678-90ab-cdef12345678",
  "status": "PENDING"
}
```

---

### Get Order

Retrieve the current status and details of an order.

**Endpoint:** `GET /api/orders/{orderId}`

**URL Parameters:**
- `orderId` (string, UUID): The ID of the order to retrieve

**Success Response:**

**Code:** `200 OK`

```json
{
  "order_id": "7d8f9e10-1234-5678-90ab-cdef12345678",
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "PROCESSING",
  "items": [
    {
      "sku": "LAPTOP-001",
      "quantity": 2
    },
    {
      "sku": "MOUSE-001",
      "quantity": 1
    }
  ],
  "created_at": "2026-03-09T10:30:00.000Z",
  "updated_at": "2026-03-09T10:30:02.500Z"
}
```

**Order Status Values:**
- `PENDING` - Order created, awaiting inventory processing
- `PROCESSING` - Inventory successfully deducted
- `COMPLETED` - Order fully processed (future use)
- `FAILED` - Order failed due to insufficient inventory or error

**Error Responses:**

**Code:** `404 Not Found`

```json
{
  "error": "Not Found",
  "message": "Order not found"
}
```

**Code:** `400 Bad Request`

```json
{
  "error": "Bad Request",
  "message": "Invalid order ID format"
}
```

**Example Request:**

```bash
curl http://localhost:8080/api/orders/7d8f9e10-1234-5678-90ab-cdef12345678
```

**Example Response (Successful Order):**

```json
{
  "order_id": "7d8f9e10-1234-5678-90ab-cdef12345678",
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "PROCESSING",
  "items": [
    {
      "sku": "LAPTOP-001",
      "quantity": 2
    }
  ],
  "created_at": "2026-03-09T10:30:00.000Z",
  "updated_at": "2026-03-09T10:30:02.500Z"
}
```

**Example Response (Failed Order):**

```json
{
  "order_id": "8e9f0a12-2345-6789-01bc-def123456789",
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "FAILED",
  "items": [
    {
      "sku": "LAPTOP-001",
      "quantity": 100
    }
  ],
  "created_at": "2026-03-09T10:35:00.000Z",
  "updated_at": "2026-03-09T10:35:03.200Z"
}
```

---

### Health Check

Check if the Order Service is running and healthy.

**Endpoint:** `GET /health`

**Success Response:**

**Code:** `200 OK`

```json
{
  "status": "healthy",
  "service": "order-service",
  "timestamp": "2026-03-09T10:30:00.000Z"
}
```

**Example Request:**

```bash
curl http://localhost:8080/health
```

---

## Event Schemas

### OrderCreated Event

Published to Kafka topic: `order-created`

```json
{
  "event_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "event_type": "OrderCreated",
  "aggregate_type": "Order",
  "aggregate_id": "7d8f9e10-1234-5678-90ab-cdef12345678",
  "timestamp": "2026-03-09T10:30:01.000Z",
  "data": {
    "order_id": "7d8f9e10-1234-5678-90ab-cdef12345678",
    "user_id": "123e4567-e89b-12d3-a456-426614174000",
    "items": [
      {
        "sku": "LAPTOP-001",
        "quantity": 2
      }
    ],
    "status": "PENDING",
    "timestamp": "2026-03-09T10:30:00.500Z"
  }
}
```

**Field Descriptions:**
- `event_id`: Unique identifier for the event
- `event_type`: Type of event (OrderCreated)
- `aggregate_type`: Type of aggregate entity (Order)
- `aggregate_id`: ID of the order
- `timestamp`: When the event was published to Kafka
- `data`: Event payload containing order details

---

### InventoryUpdated Event

Published to Kafka topic: `inventory-updated`

```json
{
  "event_id": "b2c3d4e5-f6a7-8901-bcde-f12345678901",
  "event_type": "InventoryUpdated",
  "timestamp": "2026-03-09T10:30:03.000Z",
  "data": {
    "order_id": "7d8f9e10-1234-5678-90ab-cdef12345678",
    "status": "PROCESSING",
    "items": [
      {
        "sku": "LAPTOP-001",
        "quantity": 2
      }
    ],
    "user_id": "123e4567-e89b-12d3-a456-426614174000"
  }
}
```

**Field Descriptions:**
- `event_id`: Unique identifier for the event
- `event_type`: Type of event (InventoryUpdated)
- `timestamp`: When the event was published
- `data.order_id`: ID of the order that was processed
- `data.status`: Updated order status (PROCESSING)
- `data.items`: Items that were successfully processed
- `data.user_id`: User who placed the order

---

### OrderFailed Event

Published to Kafka topic: `order-failed`

```json
{
  "event_id": "c3d4e5f6-a7b8-9012-cdef-123456789012",
  "event_type": "OrderFailed",
  "timestamp": "2026-03-09T10:35:03.000Z",
  "data": {
    "order_id": "8e9f0a12-2345-6789-01bc-def123456789",
    "status": "FAILED",
    "reason": "Insufficient inventory",
    "unavailableItems": [
      {
        "sku": "LAPTOP-001",
        "requested": 100,
        "available": 50,
        "reason": "Insufficient stock"
      }
    ],
    "user_id": "123e4567-e89b-12d3-a456-426614174000"
  }
}
```

**Field Descriptions:**
- `event_id`: Unique identifier for the event
- `event_type`: Type of event (OrderFailed)
- `timestamp`: When the event was published
- `data.order_id`: ID of the failed order
- `data.status`: Order status (FAILED)
- `data.reason`: High-level failure reason
- `data.unavailableItems`: Detailed information about unavailable items
- `data.user_id`: User who placed the order

---

## Error Codes

### HTTP Status Codes

| Code | Description | Cause |
|------|-------------|-------|
| 200 | OK | Request successful |
| 202 | Accepted | Order created and accepted for processing |
| 400 | Bad Request | Invalid request body or parameters |
| 404 | Not Found | Order not found |
| 500 | Internal Server Error | Server error during processing |

### Common Error Scenarios

#### Invalid User ID

**Request:**
```json
{
  "user_id": "not-a-uuid",
  "items": [{"sku": "LAPTOP-001", "quantity": 1}]
}
```

**Response:** `400 Bad Request`
```json
{
  "error": "Bad Request",
  "message": "\"user_id\" must be a valid GUID"
}
```

---

#### Missing Required Fields

**Request:**
```json
{
  "user_id": "123e4567-e89b-12d3-a456-426614174000"
}
```

**Response:** `400 Bad Request`
```json
{
  "error": "Bad Request",
  "message": "\"items\" is required"
}
```

---

#### Invalid Quantity

**Request:**
```json
{
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "items": [{"sku": "LAPTOP-001", "quantity": 0}]
}
```

**Response:** `400 Bad Request`
```json
{
  "error": "Bad Request",
  "message": "\"items[0].quantity\" must be greater than or equal to 1"
}
```

---

#### Empty Items Array

**Request:**
```json
{
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "items": []
}
```

**Response:** `400 Bad Request`
```json
{
  "error": "Bad Request",
  "message": "\"items\" must contain at least 1 items"
}
```

---

## Available Products (Seeded Data)

The system comes pre-seeded with the following products:

| SKU | Name | Initial Stock |
|-----|------|---------------|
| LAPTOP-001 | Dell XPS 15 Laptop | 50 |
| PHONE-001 | iPhone 15 Pro | 100 |
| TABLET-001 | iPad Air | 75 |
| HEADPHONE-001 | Sony WH-1000XM5 Headphones | 200 |
| MONITOR-001 | LG UltraWide Monitor 34" | 30 |
| KEYBOARD-001 | Mechanical Gaming Keyboard | 150 |
| MOUSE-001 | Logitech MX Master 3 | 120 |
| WEBCAM-001 | Logitech Brio 4K Webcam | 80 |

---

## Testing the API

### Example Test Flow

1. **Create an Order (Success Case):**
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "123e4567-e89b-12d3-a456-426614174000",
    "items": [{"sku": "LAPTOP-001", "quantity": 2}]
  }'
```

2. **Wait 2-3 seconds for processing**

3. **Check Order Status:**
```bash
curl http://localhost:8080/api/orders/{order_id}
```

Expected: Status should be `PROCESSING`

4. **Create an Order (Failure Case - Insufficient Stock):**
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "123e4567-e89b-12d3-a456-426614174000",
    "items": [{"sku": "LAPTOP-001", "quantity": 1000}]
  }'
```

5. **Check Order Status:**
```bash
curl http://localhost:8080/api/orders/{order_id}
```

Expected: Status should be `FAILED`

---

## Rate Limiting

Currently, no rate limiting is implemented. For production use, consider implementing rate limiting middleware.

## Authentication

Currently, no authentication is required. For production use, implement proper authentication and authorization.

## Support

For issues or questions, check the main [README.md](./README.md) for troubleshooting steps.
