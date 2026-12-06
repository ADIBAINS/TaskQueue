CREATE TABLE submission_outbox (
  id UUID PRIMARY KEY,
  job JSONB NOT NULL
);

CREATE TABLE state_manager_events (
  topic TEXT NOT NULL,
  partition INTEGER NOT NULL,
  kafka_offset BIGINT NOT NULL,
  effect JSONB NOT NULL,
  PRIMARY KEY (topic, partition, kafka_offset)
);

ALTER TABLE jobs ADD COLUMN dispatch_id UUID;
