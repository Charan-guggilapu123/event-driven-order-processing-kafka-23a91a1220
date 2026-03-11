/**
 * Order API Routes
 */
const express = require('express');
const { v4: uuidv4 } = require('uuid');
const Joi = require('joi');
const database = require('../database');
const logger = require('../logger');

const router = express.Router();

// Validation schema for create order request
const createOrderSchema = Joi.object({
  user_id: Joi.string().uuid().required(),
  items: Joi.array().items(
    Joi.object({
      sku: Joi.string().required(),
      quantity: Joi.number().integer().min(1).required()
    })
  ).min(1).required()
});

/**
 * POST /api/orders
 * Create a new order
 */
router.post('/orders', async (req, res) => {
  try {
    // Validate request body
    const { error, value } = createOrderSchema.validate(req.body);
    
    if (error) {
      logger.warn('Invalid order request', {
        error: error.details[0].message,
        body: req.body
      });
      return res.status(400).json({
        error: 'Bad Request',
        message: error.details[0].message
      });
    }

    const { user_id, items } = value;
    const orderId = uuidv4();

    // Create order with outbox event (transactional)
    const order = await database.createOrderWithOutbox(orderId, user_id, items);

    logger.info('Order created via API', {
      order_id: orderId,
      user_id,
      item_count: items.length
    });

    // Return 202 Accepted
    res.status(202).json({
      order_id: order.order_id,
      status: order.status
    });

  } catch (error) {
    logger.error('Failed to create order', { error: error.message });
    res.status(500).json({
      error: 'Internal Server Error',
      message: 'Failed to process order'
    });
  }
});

/**
 * GET /api/orders/:orderId
 * Get order by ID
 */
router.get('/orders/:orderId', async (req, res) => {
  try {
    const { orderId } = req.params;

    // Validate UUID format
    if (!Joi.string().uuid().validate(orderId).error) {
      const order = await database.getOrder(orderId);

      if (!order) {
        logger.info('Order not found', { order_id: orderId });
        return res.status(404).json({
          error: 'Not Found',
          message: 'Order not found'
        });
      }

      res.status(200).json({
        order_id: order.id,
        user_id: order.user_id,
        status: order.status,
        items: order.items,
        created_at: order.created_at,
        updated_at: order.updated_at
      });
    } else {
      res.status(400).json({
        error: 'Bad Request',
        message: 'Invalid order ID format'
      });
    }

  } catch (error) {
    logger.error('Failed to get order', {
      order_id: req.params.orderId,
      error: error.message
    });
    res.status(500).json({
      error: 'Internal Server Error',
      message: 'Failed to retrieve order'
    });
  }
});

module.exports = router;
