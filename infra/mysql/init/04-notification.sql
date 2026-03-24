CREATE DATABASE IF NOT EXISTS notification_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE notification_db;

CREATE TABLE IF NOT EXISTS notification_logs (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    notification_no VARCHAR(50) NOT NULL UNIQUE,
    order_id BIGINT NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    channel VARCHAR(30) NOT NULL,
    recipient VARCHAR(100),
    subject VARCHAR(200),
    message TEXT,
    status VARCHAR(30) NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    sent_at DATETIME NULL
);