/**
 * Configuration module for Order Service
 */
require('dotenv').config();

const config = {
  service: {
    name: 'order-service',
    port: parseInt(process.env.SERVICE_PORT || '8080', 10)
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
    clientId: 'order-service',
    topics: {
      orderCreated: 'order-created'
    }
  },
  outbox: {
    pollInterval: 2000 // milliseconds
  }
};

module.exports = config;
