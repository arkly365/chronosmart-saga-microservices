CREATE DATABASE IF NOT EXISTS inventory_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE inventory_db;

CREATE TABLE IF NOT EXISTS inventory_items (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    product_id BIGINT NOT NULL UNIQUE,
    product_name VARCHAR(100) NOT NULL,
    available_quantity INT NOT NULL,
    reserved_quantity INT NOT NULL DEFAULT 0,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO inventory_items (product_id, product_name, available_quantity, reserved_quantity)
VALUES
    (1001, 'Mechanical Keyboard', 50, 0),
    (1002, 'Wireless Mouse', 100, 0),
    (1003, 'USB-C Hub', 80, 0)
ON DUPLICATE KEY UPDATE product_name = VALUES(product_name);