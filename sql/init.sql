-- Create database if not exists
CREATE DATABASE IF NOT EXISTS orderdb;
USE orderdb;

-- Orders table
CREATE TABLE IF NOT EXISTS orders (
    id VARCHAR(36) PRIMARY KEY,
    user_id VARCHAR(36) NOT NULL,
    items JSON NOT NULL,
    status ENUM('PENDING', 'PROCESSING', 'COMPLETED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_status (status),
    INDEX idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Outbox events table for transactional outbox pattern
CREATE TABLE IF NOT EXISTS outbox_events (
    id VARCHAR(36) PRIMARY KEY,
    aggregate_type VARCHAR(50) NOT NULL,
    aggregate_id VARCHAR(36) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    payload JSON NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    processed_at TIMESTAMP NULL,
    INDEX idx_processed (processed),
    INDEX idx_created_at (created_at),
    INDEX idx_aggregate (aggregate_type, aggregate_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Inventory table
CREATE TABLE IF NOT EXISTS inventory (
    sku VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    stock INT NOT NULL DEFAULT 0,
    last_updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    CHECK (stock >= 0),
    INDEX idx_stock (stock)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Processed events table for consumer idempotency
CREATE TABLE IF NOT EXISTS processed_events (
    consumer_id VARCHAR(50) NOT NULL,
    event_id VARCHAR(36) NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (consumer_id, event_id),
    INDEX idx_processed_at (processed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Seed inventory data with at least 5 products
INSERT INTO inventory (sku, name, stock) VALUES
    ('LAPTOP-001', 'Dell XPS 15 Laptop', 50),
    ('PHONE-001', 'iPhone 15 Pro', 100),
    ('TABLET-001', 'iPad Air', 75),
    ('HEADPHONE-001', 'Sony WH-1000XM5 Headphones', 200),
    ('MONITOR-001', 'LG UltraWide Monitor 34"', 30),
    ('KEYBOARD-001', 'Mechanical Gaming Keyboard', 150),
    ('MOUSE-001', 'Logitech MX Master 3', 120),
    ('WEBCAM-001', 'Logitech Brio 4K Webcam', 80)
ON DUPLICATE KEY UPDATE stock=stock;

-- Create a view for easier querying of unprocessed outbox events
CREATE OR REPLACE VIEW unprocessed_outbox_events AS
SELECT * FROM outbox_events
WHERE processed = FALSE
ORDER BY created_at ASC;
