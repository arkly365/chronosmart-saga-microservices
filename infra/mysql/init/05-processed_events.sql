CREATE TABLE IF NOT EXISTS processed_events (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    event_id VARCHAR(100) NOT NULL,  
    consumer_name VARCHAR(100) NOT NULL,  
    processed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    UNIQUE KEY uk_processed_event (event_id, consumer_name)  
);