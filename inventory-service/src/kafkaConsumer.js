/**
 * Kafka Consumer for Inventory Service
 */
const { Kafka } = require('kafkajs');
const config = require('./config');
const logger = require('./logger');
const inventoryLogic = require('./inventoryLogic');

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
    this.producer = null; // For publishing InventoryUpdated/OrderFailed events and DLQ
    this.retryAttempts = new Map(); // Track retry attempts per message
  }

  /**
   * Start Kafka consumer and producer
   */
  async start() {
    try {
      // Initialize consumer
      this.consumer = this.kafka.consumer({
        groupId: config.kafka.groupId,
        sessionTimeout: 30000,
        heartbeatInterval: 3000
      });

      // Initialize producer for publishing events
      this.producer = this.kafka.producer({
        allowAutoTopicCreation: true,
        idempotent: true
      });

      await this.consumer.connect();
      await this.producer.connect();

      // Subscribe to topics
      await this.consumer.subscribe({
        topic: config.kafka.topics.orderCreated,
        fromBeginning: false
      });

      logger.info('Kafka consumer started', {
        group_id: config.kafka.groupId,
        topics: [config.kafka.topics.orderCreated]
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
   * Stop Kafka consumer and producer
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
    const messageKey = message.key ? message.key.toString() : null;
    const messageValue = message.value.toString();
    
    try {
      const event = JSON.parse(messageValue);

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
      // Process based on event type
      if (event.event_type === 'OrderCreated') {
        const result = await inventoryLogic.processOrderCreatedEvent(event);

        // Publish result event
        if (result.success && result.status === 'PROCESSING') {
          await this.publishInventoryUpdatedEvent(result);
        } else if (!result.success) {
          await this.publishOrderFailedEvent(result);
        }
      }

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
        // Increment retry count
        this.retryAttempts.set(messageId, currentRetries + 1);

        // Calculate delay with exponential backoff
        const delay = config.retry.initialDelay * Math.pow(config.retry.multiplier, currentRetries);

        logger.info('Retrying message', {
          event_id: event.event_id,
          retry_attempt: currentRetries + 1,
          delay_ms: delay
        });

        // Wait before retrying
        await new Promise(resolve => setTimeout(resolve, delay));

        // Retry processing
        await this.processMessageWithRetry(event, topic, partition, message);
      } else {
        // Max retries exceeded - send to DLQ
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
   * Publish InventoryUpdated event
   */
  async publishInventoryUpdatedEvent(result) {
    try {
      const event = {
        event_id: require('crypto').randomUUID(),
        event_type: 'InventoryUpdated',
        timestamp: new Date().toISOString(),
        data: {
          order_id: result.order_id,
          status: result.status,
          items: result.items,
          user_id: result.user_id
        }
      };

      await this.producer.send({
        topic: config.kafka.topics.inventoryUpdated,
        messages: [{
          key: result.order_id,
          value: JSON.stringify(event)
        }]
      });

      logger.info('InventoryUpdated event published', {
        order_id: result.order_id,
        event_id: event.event_id
      });
    } catch (error) {
      logger.error('Failed to publish InventoryUpdated event', {
        order_id: result.order_id,
        error: error.message
      });
      throw error;
    }
  }

  /**
   * Publish OrderFailed event
   */
  async publishOrderFailedEvent(result) {
    try {
      const event = {
        event_id: require('crypto').randomUUID(),
        event_type: 'OrderFailed',
        timestamp: new Date().toISOString(),
        data: {
          order_id: result.order_id,
          status: result.status,
          reason: result.reason,
          unavailableItems: result.unavailableItems,
          user_id: result.user_id
        }
      };

      await this.producer.send({
        topic: config.kafka.topics.orderFailed,
        messages: [{
          key: result.order_id,
          value: JSON.stringify(event)
        }]
      });

      logger.info('OrderFailed event published', {
        order_id: result.order_id,
        event_id: event.event_id,
        reason: result.reason
      });
    } catch (error) {
      logger.error('Failed to publish OrderFailed event', {
        order_id: result.order_id,
        error: error.message
      });
      throw error;
    }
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
      logger.error('Failed to send message to DLQ', {
        error: error.message
      });
    }
  }
}

// Export singleton instance
module.exports = new KafkaConsumerManager();
