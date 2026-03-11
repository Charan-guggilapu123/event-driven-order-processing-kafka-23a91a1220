/**
 * Outbox Processor - Polls outbox table and publishes events to Kafka
 */
const config = require('./config');
const database = require('./database');
const kafkaProducer = require('./kafkaProducer');
const logger = require('./logger');

class OutboxProcessor {
  constructor() {
    this.isRunning = false;
    this.intervalId = null;
  }

  /**
   * Start outbox processor
   */
  start() {
    if (this.isRunning) {
      logger.warn('Outbox processor already running');
      return;
    }

    this.isRunning = true;
    logger.info('Starting outbox processor', {
      poll_interval: config.outbox.pollInterval
    });

    // Poll immediately and then at intervals
    this.processOutboxEvents();
    this.intervalId = setInterval(
      () => this.processOutboxEvents(),
      config.outbox.pollInterval
    );
  }

  /**
   * Stop outbox processor
   */
  stop() {
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
    }
    this.isRunning = false;
    logger.info('Outbox processor stopped');
  }

  /**
   * Process unprocessed outbox events
   */
  async processOutboxEvents() {
    try {
      const events = await database.getUnprocessedOutboxEvents(50);

      if (events.length === 0) {
        return;
      }

      logger.info(`Processing ${events.length} outbox events`);

      for (const event of events) {
        await this.processEvent(event);
      }
    } catch (error) {
      logger.error('Error processing outbox events', { error: error.message });
    }
  }

  /**
   * Process a single outbox event
   */
  async processEvent(event) {
    try {
      // Determine topic based on event type
      const topic = this.getTopicForEventType(event.event_type);

      // Prepare event payload
      const eventPayload = {
        event_id: event.id,
        event_type: event.event_type,
        aggregate_type: event.aggregate_type,
        aggregate_id: event.aggregate_id,
        timestamp: event.created_at ? event.created_at.toISOString() : new Date().toISOString(),
        data: event.payload
      };

      // Send to Kafka
      await kafkaProducer.sendEvent(topic, eventPayload, event.aggregate_id);

      // Mark as processed
      await database.markOutboxEventProcessed(event.id);

      logger.info('Outbox event processed', {
        event_id: event.id,
        event_type: event.event_type,
        topic
      });
    } catch (error) {
      logger.error('Failed to process outbox event', {
        event_id: event.id,
        error: error.message
      });
      // Do not mark as processed - will retry on next poll
    }
  }

  /**
   * Get Kafka topic for event type
   */
  getTopicForEventType(eventType) {
    const topicMap = {
      'OrderCreated': config.kafka.topics.orderCreated,
      // Add more event type mappings as needed
    };

    return topicMap[eventType] || 'unknown-events';
  }
}

// Export singleton instance
module.exports = new OutboxProcessor();
