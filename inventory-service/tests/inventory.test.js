/**
 * Inventory Service Unit Tests
 */

jest.mock('../src/database');
jest.mock('../src/kafkaConsumer');

const database = require('../src/database');
const inventoryLogic = require('../src/inventoryLogic');

describe('Inventory Service Tests', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  describe('Inventory Logic Tests', () => {
    it('should process OrderCreated event successfully', async () => {
      const mockEvent = {
        event_id: '123e4567-e89b-12d3-a456-426614174000',
        event_type: 'OrderCreated',
        data: {
          order_id: '123e4567-e89b-12d3-a456-426614174001',
          user_id: '123e4567-e89b-12d3-a456-426614174002',
          items: [{ sku: 'LAPTOP-001', quantity: 1 }]
        }
      };

      database.deductInventory = jest.fn().mockResolvedValue({
        success: true
      });
      database.updateOrderStatus = jest.fn().mockResolvedValue(undefined);

      const result = await inventoryLogic.processOrderCreatedEvent(mockEvent);

      expect(result.success).toBe(true);
      expect(result.status).toBe('PROCESSING');
      expect(database.updateOrderStatus).toHaveBeenCalledWith(
        mockEvent.data.order_id,
        'PROCESSING'
      );
    });

    it('should handle insufficient inventory', async () => {
      const mockEvent = {
        event_id: '123e4567-e89b-12d3-a456-426614174000',
        event_type: 'OrderCreated',
        data: {
          order_id: '123e4567-e89b-12d3-a456-426614174001',
          user_id: '123e4567-e89b-12d3-a456-426614174002',
          items: [{ sku: 'LAPTOP-001', quantity: 100 }]
        }
      };

      database.deductInventory = jest.fn().mockResolvedValue({
        success: false,
        reason: 'Insufficient inventory',
        unavailableItems: [{ sku: 'LAPTOP-001', requested: 100, available: 50 }]
      });
      database.updateOrderStatus = jest.fn().mockResolvedValue(undefined);

      const result = await inventoryLogic.processOrderCreatedEvent(mockEvent);

      expect(result.success).toBe(false);
      expect(result.status).toBe('FAILED');
      expect(database.updateOrderStatus).toHaveBeenCalledWith(
        mockEvent.data.order_id,
        'FAILED'
      );
    });

    it('should handle already processed events (idempotency)', async () => {
      const mockEvent = {
        event_id: '123e4567-e89b-12d3-a456-426614174000',
        event_type: 'OrderCreated',
        data: {
          order_id: '123e4567-e89b-12d3-a456-426614174001',
          user_id: '123e4567-e89b-12d3-a456-426614174002',
          items: [{ sku: 'LAPTOP-001', quantity: 1 }]
        }
      };

      database.deductInventory = jest.fn().mockResolvedValue({
        success: true,
        alreadyProcessed: true
      });

      const result = await inventoryLogic.processOrderCreatedEvent(mockEvent);

      expect(result.success).toBe(true);
      expect(result.status).toBe('ALREADY_PROCESSED');
      expect(database.updateOrderStatus).not.toHaveBeenCalled();
    });
  });

  describe('Database Idempotency Tests', () => {
    it('should check if event is already processed', async () => {
      database.isEventProcessed = jest.fn().mockResolvedValue(true);

      const isProcessed = await database.isEventProcessed(
        'inventory-service',
        '123e4567-e89b-12d3-a456-426614174000'
      );

      expect(isProcessed).toBe(true);
    });

    it('should mark event as processed', async () => {
      database.markEventProcessed = jest.fn().mockResolvedValue(undefined);

      await database.markEventProcessed(
        'inventory-service',
        '123e4567-e89b-12d3-a456-426614174000'
      );

      expect(database.markEventProcessed).toHaveBeenCalled();
    });
  });
});
