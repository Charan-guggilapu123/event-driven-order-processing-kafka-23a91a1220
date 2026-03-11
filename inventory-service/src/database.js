/**
 * Database module for Inventory Service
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

  /**
   * Check inventory availability for items
   */
  async checkInventoryAvailability(items) {
    const connection = await this.pool.getConnection();
    
    try {
      const unavailableItems = [];

      for (const item of items) {
        const query = `
          SELECT sku, name, stock
          FROM inventory
          WHERE sku = ?
        `;
        const [rows] = await connection.execute(query, [item.sku]);

        if (rows.length === 0) {
          unavailableItems.push({
            sku: item.sku,
            reason: 'Product not found'
          });
        } else if (rows[0].stock < item.quantity) {
          unavailableItems.push({
            sku: item.sku,
            requested: item.quantity,
            available: rows[0].stock,
            reason: 'Insufficient stock'
          });
        }
      }

      return {
        available: unavailableItems.length === 0,
        unavailableItems
      };
    } finally {
      connection.release();
    }
  }

  /**
   * Deduct inventory for order items (with idempotency)
   */
  async deductInventory(orderId, items, eventId) {
    const connection = await this.pool.getConnection();
    
    try {
      await connection.beginTransaction();

      // Check if already processed
      const isProcessed = await this.isEventProcessed(config.service.name, eventId);
      if (isProcessed) {
        logger.info('Event already processed, skipping', {
          event_id: eventId,
          order_id: orderId
        });
        await connection.rollback();
        return { success: true, alreadyProcessed: true };
      }

      // Check availability
      const availability = await this.checkInventoryAvailability(items);
      if (!availability.available) {
        await connection.rollback();
        return {
          success: false,
          reason: 'Insufficient inventory',
          unavailableItems: availability.unavailableItems
        };
      }

      // Deduct stock
      for (const item of items) {
        const query = `
          UPDATE inventory
          SET stock = stock - ?, last_updated_at = NOW()
          WHERE sku = ? AND stock >= ?
        `;
        const [result] = await connection.execute(query, [
          item.quantity,
          item.sku,
          item.quantity
        ]);

        if (result.affectedRows === 0) {
          await connection.rollback();
          return {
            success: false,
            reason: 'Concurrent stock update conflict',
            sku: item.sku
          };
        }
      }

      // Mark event as processed
      const markQuery = `
        INSERT INTO processed_events (consumer_id, event_id, processed_at)
        VALUES (?, ?, NOW())
      `;
      await connection.execute(markQuery, [config.service.name, eventId]);

      await connection.commit();

      logger.info('Inventory deducted successfully', {
        order_id: orderId,
        event_id: eventId,
        items: items.length
      });

      return { success: true };

    } catch (error) {
      await connection.rollback();
      logger.error('Failed to deduct inventory', {
        order_id: orderId,
        event_id: eventId,
        error: error.message
      });
      throw error;
    } finally {
      connection.release();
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
