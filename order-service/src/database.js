/**
 * Database module for Order Service
 */
const mysql = require('mysql2/promise');
const { v4: uuidv4 } = require('uuid');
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
   * Create an order and outbox event in a single transaction
   * Implements Transactional Outbox pattern
   */
  async createOrderWithOutbox(orderId, userId, items) {
    const connection = await this.pool.getConnection();
    
    try {
      // Start transaction
      await connection.beginTransaction();

      // Insert order
      const orderQuery = `
        INSERT INTO orders (id, user_id, items, status, created_at, updated_at)
        VALUES (?, ?, ?, 'PENDING', NOW(), NOW())
      `;
      await connection.execute(orderQuery, [orderId, userId, JSON.stringify(items)]);

      // Create outbox event
      const eventId = uuidv4();
      const eventPayload = {
        order_id: orderId,
        user_id: userId,
        items: items,
        status: 'PENDING',
        timestamp: new Date().toISOString()
      };

      const outboxQuery = `
        INSERT INTO outbox_events 
        (id, aggregate_type, aggregate_id, event_type, payload, created_at, processed)
        VALUES (?, ?, ?, ?, ?, NOW(), FALSE)
      `;
      await connection.execute(outboxQuery, [
        eventId,
        'Order',
        orderId,
        'OrderCreated',
        JSON.stringify(eventPayload)
      ]);

      // Commit transaction
      await connection.commit();

      logger.info('Order created with outbox event', {
        order_id: orderId,
        event_id: eventId,
        user_id: userId,
        item_count: items.length
      });

      return {
        order_id: orderId,
        status: 'PENDING',
        user_id: userId,
        items: items
      };

    } catch (error) {
      await connection.rollback();
      logger.error('Failed to create order with outbox', {
        order_id: orderId,
        user_id: userId,
        error: error.message
      });
      throw error;
    } finally {
      connection.release();
    }
  }

  /**
   * Get order by ID
   */
  async getOrder(orderId) {
    try {
      const query = `
        SELECT id, user_id, items, status, created_at, updated_at
        FROM orders
        WHERE id = ?
      `;
      const [rows] = await this.pool.execute(query, [orderId]);
      
      if (rows.length === 0) {
        return null;
      }

      const order = rows[0];
      
      // Parse JSON items
      order.items = typeof order.items === 'string' ? JSON.parse(order.items) : order.items;
      
      // Convert dates to ISO format
      order.created_at = order.created_at ? order.created_at.toISOString() : null;
      order.updated_at = order.updated_at ? order.updated_at.toISOString() : null;

      return order;
    } catch (error) {
      logger.error('Failed to get order', { order_id: orderId, error: error.message });
      throw error;
    }
  }

  /**
   * Get unprocessed outbox events
   */
  async getUnprocessedOutboxEvents(limit = 100) {
    try {
      const safeLimit = Number.isInteger(limit) && limit > 0
        ? Math.min(limit, 1000)
        : 100;

      const query = `
        SELECT id, aggregate_type, aggregate_id, event_type, payload, created_at
        FROM outbox_events
        WHERE processed = FALSE
        ORDER BY created_at ASC
        LIMIT ${safeLimit}
      `;
      const [rows] = await this.pool.query(query);

      return rows.map(row => ({
        ...row,
        payload: typeof row.payload === 'string' ? JSON.parse(row.payload) : row.payload
      }));
    } catch (error) {
      logger.error('Failed to get unprocessed outbox events', { error: error.message });
      throw error;
    }
  }

  /**
   * Mark an outbox event as processed
   */
  async markOutboxEventProcessed(eventId) {
    try {
      const query = `
        UPDATE outbox_events
        SET processed = TRUE, processed_at = NOW()
        WHERE id = ?
      `;
      await this.pool.execute(query, [eventId]);
    } catch (error) {
      logger.error('Failed to mark outbox event as processed', {
        event_id: eventId,
        error: error.message
      });
      throw error;
    }
  }

  /**
   * Update order status
   */
  async updateOrderStatus(orderId, status) {
    try {
      const query = `
        UPDATE orders
        SET status = ?, updated_at = NOW()
        WHERE id = ?
      `;
      await this.pool.execute(query, [status, orderId]);
      
      logger.info('Order status updated', { order_id: orderId, status });
    } catch (error) {
      logger.error('Failed to update order status', {
        order_id: orderId,
        status,
        error: error.message
      });
      throw error;
    }
  }
}

// Export singleton instance
module.exports = new Database();
