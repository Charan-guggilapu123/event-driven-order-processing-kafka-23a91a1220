/**
 * Kafka Producer module for Order Service
 */
const { Kafka } = require('kafkajs');
const config = require('./config');
const logger = require('./logger');

class KafkaProducerManager {
  constructor() {
    this.kafka = new Kafka({
      clientId: config.kafka.clientId,
      brokers: config.kafka.brokers,
      retry: {
        retries: 3,
        initialRetryTime: 100,
        multiplier: 2
      }
    });
    this.producer = null;
  }

  /**
   * Start Kafka producer
   */
  async start() {
    try {
      this.producer = this.kafka.producer({
        allowAutoTopicCreation: true,
        idempotent: true,
        maxInFlightRequests: 1,
        transactionalId: `${config.kafka.clientId}-producer`
      });

      await this.producer.connect();
      logger.info('Kafka producer started', {
        brokers: config.kafka.brokers.join(',')
      });
    } catch (error) {
      logger.error('Failed to start Kafka producer', { error: error.message });
      throw error;
    }
  }

  /**
   * Stop Kafka producer
   */
  async stop() {
    if (this.producer) {
      await this.producer.disconnect();
      logger.info('Kafka producer stopped');
    }
  }

  /**
   * Send event to Kafka topic
   */
  async sendEvent(topic, event, key = null) {
    if (!this.producer) {
      throw new Error('Kafka producer not initialized');
    }

    try {
      const message = {
        key: key,
        value: JSON.stringify(event),
        headers: {
          'event-type': event.event_type || 'unknown',
          'timestamp': new Date().toISOString()
        }
      };

      const result = await this.producer.send({
        topic,
        messages: [message],
        acks: -1 // Wait for all replicas
      });

      logger.info('Event sent to Kafka', {
        topic,
        partition: result[0].partition,
        offset: result[0].offset,
        event_type: event.event_type || 'unknown'
      });

      return result;
    } catch (error) {
      logger.error('Failed to send event to Kafka', {
        topic,
        event,
        error: error.message
      });
      throw error;
    }
  }
}

// Export singleton instance
module.exports = new KafkaProducerManager();
