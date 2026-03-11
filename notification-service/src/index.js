/**
 * Notification Service - Main Entry Point
 */
const config = require('./config');
const logger = require('./logger');
const database = require('./database');
const kafkaConsumer = require('./kafkaConsumer');

/**
 * Start the Notification Service
 */
async function start() {
  try {
    logger.info('Starting Notification Service...');

    // Connect to database
    await database.connect();

    // Start Kafka consumer
    await kafkaConsumer.start();

    logger.info('Notification Service started successfully', {
      service: config.service.name
    });

  } catch (error) {
    logger.error('Failed to start Notification Service', { error: error.message });
    process.exit(1);
  }
}

/**
 * Graceful shutdown
 */
async function shutdown(signal) {
  logger.info(`Received ${signal}, starting graceful shutdown`);

  try {
    // Stop Kafka consumer
    await kafkaConsumer.stop();

    // Disconnect database
    await database.disconnect();

    logger.info('Graceful shutdown complete');
    process.exit(0);
  } catch (error) {
    logger.error('Error during shutdown', { error: error.message });
    process.exit(1);
  }
}

// Register shutdown handlers
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

// Start the service
start();
