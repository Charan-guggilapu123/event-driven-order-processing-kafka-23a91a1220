/**
 * Database module for Notification Service
 */
const mysql = require('mysql2/promise');
const config = require('./config');
const logger = require('./logger');

class Database {
  constructor() {
    this.pool = null;
  }

  /**
   * Initialize database connection pool
   */
  async connect() {
    try {
      this.pool = mysql.createPool(config.mysql);
      
      // Test connection
      const connection = await this.pool.getConnection();
      await connection.ping();
      connection.release();
      
      logger.info('Database connection pool created', {
        host: config.mysql.host,
        database: config.mysql.database
      });
    } catch (error) {
      logger.error('Failed to create database pool', { error: error.message });
      throw error;
    }
  }

  /**
   * Close database connection pool
   */
  async disconnect() {
    if (this.pool) {
      await this.pool.end();
      logger.info('Database connection pool closed');
    }
  }

  /**
   * Check if event has already been processed (idempotency)
   */
  async isEventProcessed(consumerId, eventId) {
    try {
      const query = `
        SELECT COUNT(*) as count
        FROM processed_events
        WHERE consumer_id = ? AND event_id = ?
      `;
      const [rows] = await this.pool.execute(query, [consumerId, eventId]);
      return rows[0].count > 0;
    } catch (error) {
      logger.error('Failed to check event processing status', {
        consumer_id: consumerId,
        event_id: eventId,
        error: error.message
      });
      throw error;
    }
  }

  /**
   * Mark event as processed
   */
  async markEventProcessed(consumerId, eventId) {
    try {
      const query = `
        INSERT INTO processed_events (consumer_id, event_id, processed_at)
        VALUES (?, ?, NOW())
        ON DUPLICATE KEY UPDATE processed_at = NOW()
      `;
      await this.pool.execute(query, [consumerId, eventId]);
    } catch (error) {
      logger.error('Failed to mark event as processed', {
        consumer_id: consumerId,
        event_id: eventId,
        error: error.message
      });
      throw error;
    }
  }
}

// Export singleton instance
module.exports = new Database();
