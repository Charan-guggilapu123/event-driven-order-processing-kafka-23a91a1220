/**
 * Order Service - Main Entry Point
 */
const express = require('express');
const config = require('./config');
const logger = require('./logger');
const database = require('./database');
const kafkaProducer = require('./kafkaProducer');
const outboxProcessor = require('./outboxProcessor');
const ordersRouter = require('./api/orders');

const app = express();

// Middleware
app.use(express.json());

// Request logging middleware
app.use((req, res, next) => {
  logger.info('Incoming request', {
    method: req.method,
    path: req.path,
    ip: req.ip
  });
  next();
});

// Health check endpoint
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'healthy',
    service: config.service.name,
    timestamp: new Date().toISOString()
  });
});

// API routes
app.use('/api', ordersRouter);

// 404 handler
app.use((req, res) => {
  res.status(404).json({
    error: 'Not Found',
    message: 'The requested resource does not exist'
  });
});

// Error handler
app.use((err, req, res, next) => {
  logger.error('Unhandled error', { error: err.message, stack: err.stack });
  res.status(500).json({
    error: 'Internal Server Error',
    message: 'An unexpected error occurred'
  });
});

/**
 * Start the application
 */
async function start() {
  try {
    logger.info('Starting Order Service...');

    // Connect to database
    await database.connect();

    // Start Kafka producer
    await kafkaProducer.start();

    // Start outbox processor
    outboxProcessor.start();

    // Start HTTP server
    const server = app.listen(config.service.port, () => {
      logger.info(`Order Service listening on port ${config.service.port}`, {
        port: config.service.port,
        env: process.env.NODE_ENV || 'development'
      });
    });

    // Graceful shutdown
    const shutdown = async (signal) => {
      logger.info(`Received ${signal}, starting graceful shutdown`);
      
      server.close(async () => {
        logger.info('HTTP server closed');
        
        // Stop outbox processor
        outboxProcessor.stop();
        
        // Disconnect Kafka producer
        await kafkaProducer.stop();
        
        // Disconnect database
        await database.disconnect();
        
        logger.info('Graceful shutdown complete');
        process.exit(0);
      });

      // Force shutdown after 10 seconds
      setTimeout(() => {
        logger.error('Forced shutdown after timeout');
        process.exit(1);
      }, 10000);
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));

  } catch (error) {
    logger.error('Failed to start Order Service', { error: error.message });
    process.exit(1);
  }
}

// Start the application only when run directly (not when required by tests)
if (require.main === module) {
  start();
}

module.exports = app;
