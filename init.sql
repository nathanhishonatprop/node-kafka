CREATE TABLE listings (
                          id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                          listing_master_id VARCHAR(100) UNIQUE NOT NULL,
                          event_type VARCHAR(20) NOT NULL,
                          school_rating INT,
                          neighborhood_safety VARCHAR(50),
                          event_timestamp TIMESTAMP NOT NULL,
                          processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE outbox_events (
                               id          SERIAL PRIMARY KEY,
                               event_type  VARCHAR(50) NOT NULL,
                               entity_id   VARCHAR(100) NOT NULL,
                               payload     JSONB NOT NULL,
                               created_at  TIMESTAMP DEFAULT NOW(),
                               processed_at TIMESTAMP
);

CREATE TABLE dead_letter_queue (
                                   id             SERIAL PRIMARY KEY,
                                   topic          VARCHAR(255),
                                   kafka_partition INTEGER,
                                   kafka_offset   BIGINT,
                                   payload        TEXT,
                                   error          TEXT,
                                   created_at     TIMESTAMP DEFAULT NOW()
);