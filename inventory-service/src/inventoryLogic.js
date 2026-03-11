/**
 * Inventory Logic for processing order events
 */
const database = require('./database');
const logger = require('./logger');

class InventoryLogic {
  /**
   * Process OrderCreated event
   */
  async processOrderCreatedEvent(event) {
    const { event_id, data } = event;
    const { order_id, items, user_id } = data;

    logger.info('Processing OrderCreated event', {
      event_id,
      order_id,
      user_id,
      item_count: items.length
    });

    try {
      // Attempt to deduct inventory
      const result = await database.deductInventory(order_id, items, event_id);

      if (result.alreadyProcessed) {
        logger.info('Order already processed (idempotent)', { order_id, event_id });
        return {
          success: true,
          status: 'ALREADY_PROCESSED'
        };
      }

      if (result.success) {
        // Update order status to PROCESSING
        await database.updateOrderStatus(order_id, 'PROCESSING');

        logger.info('Inventory deducted, order updated to PROCESSING', {
          order_id,
          event_id
        });

        return {
          success: true,
          status: 'PROCESSING',
          order_id,
          items,
          user_id
        };
      } else {
        // Insufficient inventory - mark order as FAILED
        await database.updateOrderStatus(order_id, 'FAILED');

        logger.warn('Insufficient inventory, order marked as FAILED', {
          order_id,
          event_id,
          reason: result.reason,
          unavailableItems: result.unavailableItems
        });

        return {
          success: false,
          status: 'FAILED',
          order_id,
          reason: result.reason,
          unavailableItems: result.unavailableItems,
          user_id
        };
      }

    } catch (error) {
      logger.error('Error processing OrderCreated event', {
        event_id,
        order_id,
        error: error.message
      });
      throw error;
    }
  }
}

// Export singleton instance
module.exports = new InventoryLogic();
