/**
 * Kafka Consumer for Notification Service
 */
const { Kafka } = require('kafkajs');
const config = require('./config');
const logger = require('./logger');
const database = require('./database');

class KafkaConsumerManager {
  constructor() {
    this.kafka = new Kafka({
      clientId: config.kafka.clientId,
      brokers: config.kafka.brokers,
      retry: {
        retries: config.retry.maxRetries,
        initialRetryTime: config.retry.initialDelay,
        multiplier: config.retry.multiplier
      }
    });
    this.consumer = null;
    this.producer = null; // For DLQ
    this.retryAttempts = new Map();
  }

  /**
   * Start Kafka consumer
   */
  async start() {
    try {
      this.consumer = this.kafka.consumer({
        groupId: config.kafka.groupId,
        sessionTimeout: 30000,
        heartbeatInterval: 3000
      });

      this.producer = this.kafka.producer({
        allowAutoTopicCreation: true
      });

      await this.consumer.connect();
      await this.producer.connect();

      // Subscribe to multiple topics
      await this.consumer.subscribe({
        topics: [
          config.kafka.topics.orderCreated,
          config.kafka.topics.inventoryUpdated,
          config.kafka.topics.orderFailed
        ],
        fromBeginning: false
      });

      logger.info('Kafka consumer started', {
        group_id: config.kafka.groupId,
        topics: [
          config.kafka.topics.orderCreated,
          config.kafka.topics.inventoryUpdated,
          config.kafka.topics.orderFailed
        ]
      });

      // Start consuming messages
      await this.consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          await this.handleMessage(topic, partition, message);
        }
      });

    } catch (error) {
      logger.error('Failed to start Kafka consumer', { error: error.message });
      throw error;
    }
  }

  /**
   * Stop Kafka consumer
   */
  async stop() {
    if (this.consumer) {
      await this.consumer.disconnect();
      logger.info('Kafka consumer stopped');
    }
    if (this.producer) {
      await this.producer.disconnect();
      logger.info('Kafka producer stopped');
    }
  }

  /**
   * Handle incoming Kafka message
   */
  async handleMessage(topic, partition, message) {
    try {
      const event = JSON.parse(message.value.toString());

      logger.info('Received message', {
        topic,
        partition,
        offset: message.offset,
        event_type: event.event_type,
        event_id: event.event_id
      });

      // Process message with retry logic
      await this.processMessageWithRetry(event, topic, partition, message);

    } catch (error) {
      logger.error('Failed to handle message', {
        topic,
        partition,
        offset: message.offset,
        error: error.message
      });
      
      // Send to DLQ
      await this.sendToDLQ(message, topic, error.message);
    }
  }

  /**
   * Process message with exponential backoff retry
   */
  async processMessageWithRetry(event, topic, partition, message) {
    const messageId = `${topic}-${partition}-${message.offset}`;
    const currentRetries = this.retryAttempts.get(messageId) || 0;

    try {
      // Check idempotency
      const isProcessed = await database.isEventProcessed(
        config.service.name,
        event.event_id
      );

      if (isProcessed) {
        logger.info('Event already processed (idempotent)', {
          event_id: event.event_id,
          event_type: event.event_type
        });
        this.retryAttempts.delete(messageId);
        return;
      }

      // Process based on event type
      switch (event.event_type) {
        case 'OrderCreated':
          await this.sendOrderCreatedNotification(event);
          break;
        case 'InventoryUpdated':
          await this.sendInventoryUpdatedNotification(event);
          break;
        case 'OrderFailed':
          await this.sendOrderFailedNotification(event);
          break;
        default:
          logger.warn('Unknown event type', { event_type: event.event_type });
      }

      // Mark as processed
      await database.markEventProcessed(config.service.name, event.event_id);

      // Clear retry attempts on success
      this.retryAttempts.delete(messageId);

    } catch (error) {
      logger.error('Error processing message', {
        event_id: event.event_id,
        retry_attempt: currentRetries + 1,
        error: error.message
      });

      // Check if we should retry
      if (currentRetries < config.retry.maxRetries) {
        this.retryAttempts.set(messageId, currentRetries + 1);

        const delay = config.retry.initialDelay * Math.pow(config.retry.multiplier, currentRetries);

        logger.info('Retrying message', {
          event_id: event.event_id,
          retry_attempt: currentRetries + 1,
          delay_ms: delay
        });

        await new Promise(resolve => setTimeout(resolve, delay));
        await this.processMessageWithRetry(event, topic, partition, message);
      } else {
        logger.error('Max retries exceeded, sending to DLQ', {
          event_id: event.event_id,
          retries: currentRetries
        });

        await this.sendToDLQ(message, topic, error.message);
        this.retryAttempts.delete(messageId);
      }
    }
  }

  /**
   * Send OrderCreated notification
   */
  async sendOrderCreatedNotification(event) {
    const { data } = event;
    
    logger.info('📧 NOTIFICATION: Order Created', {
      notification_type: 'ORDER_CREATED',
      order_id: data.order_id,
      user_id: data.user_id,
      item_count: data.items.length,
      status: data.status,
      message: `Order ${data.order_id} has been created and is pending processing. User: ${data.user_id}, Items: ${data.items.length}`
    });
  }

  /**
   * Send InventoryUpdated notification
   */
  async sendInventoryUpdatedNotification(event) {
    const { data } = event;
    
    logger.info('📧 NOTIFICATION: Inventory Updated - Order Success', {
      notification_type: 'ORDER_SUCCESS',
      order_id: data.order_id,
      user_id: data.user_id,
      status: data.status,
      message: `Great news! Order ${data.order_id} has been successfully processed. Your items are being prepared for shipment. User: ${data.user_id}`
    });
  }

  /**
   * Send OrderFailed notification
   */
  async sendOrderFailedNotification(event) {
    const { data } = event;
    
    logger.info('📧 NOTIFICATION: Order Failed', {
      notification_type: 'ORDER_FAILED',
      order_id: data.order_id,
      user_id: data.user_id,
      status: data.status,
      reason: data.reason,
      unavailable_items: data.unavailableItems,
      message: `Unfortunately, order ${data.order_id} could not be processed. Reason: ${data.reason}. User: ${data.user_id}`
    });
  }

  /**
   * Send message to Dead Letter Queue
   */
  async sendToDLQ(message, originalTopic, errorMessage) {
    try {
      const dlqMessage = {
        original_topic: originalTopic,
        original_partition: message.partition,
        original_offset: message.offset,
        original_key: message.key ? message.key.toString() : null,
        original_value: message.value.toString(),
        error: errorMessage,
        timestamp: new Date().toISOString()
      };

      await this.producer.send({
        topic: config.kafka.topics.dlq,
        messages: [{
          key: message.key,
          value: JSON.stringify(dlqMessage)
        }]
      });

      logger.warn('Message sent to DLQ', {
        original_topic: originalTopic,
        dlq_topic: config.kafka.topics.dlq,
        error: errorMessage
      });
    } catch (error) {
      logger.error('Failed to send message to DLQ', { error: error.message });
    }
  }
}

// Export singleton instance
module.exports = new KafkaConsumerManager();
