-- Clean domain table containing strictly business data
CREATE TABLE listings (
                          id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                          listing_master_id VARCHAR(100) UNIQUE NOT NULL, -- Matches JavaScript key
                          event_type VARCHAR(20) NOT NULL,                -- Matches JavaScript key
                          school_rating INT,
                          neighborhood_safety VARCHAR(50),
                          event_timestamp TIMESTAMP NOT NULL,             -- Matches JavaScript key
                          processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dedicated Kafka ingestion tracking table
CREATE TABLE IF NOT EXISTS kafka_offsets_processed (
                                                       kafka_offset BIGINT PRIMARY KEY,
                                                       kafka_partition INT NOT NULL,
                                                       kafka_topic VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
