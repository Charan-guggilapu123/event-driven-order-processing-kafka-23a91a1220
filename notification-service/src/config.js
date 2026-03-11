/**
 * Configuration module for Notification Service
 */
require('dotenv').config();

const config = {
  service: {
    name: process.env.SERVICE_NAME || 'notification-service'
  },
  mysql: {
    host: process.env.MYSQL_HOST || 'localhost',
    port: parseInt(process.env.MYSQL_PORT || '3306', 10),
    database: process.env.MYSQL_DATABASE || 'orderdb',
    user: process.env.MYSQL_USER || 'orderuser',
    password: process.env.MYSQL_PASSWORD || 'orderpass',
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0
  },
  kafka: {
    brokers: (process.env.KAFKA_BOOTSTRAP_SERVERS || 'localhost:9092').split(','),
    clientId: 'notification-service',
    groupId: 'notification-consumer-group',
    topics: {
      orderCreated: 'order-created',
      inventoryUpdated: 'inventory-updated',
      orderFailed: 'order-failed',
      dlq: 'notification-dlq'
    }
  },
  retry: {
    maxRetries: 3,
    initialDelay: 1000, // milliseconds
    multiplier: 2
  }
};

module.exports = config;
