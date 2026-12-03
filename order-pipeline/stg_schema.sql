-- Учебная рабочая схема. Ограничения нужно сверить с DDL урока.
CREATE SCHEMA IF NOT EXISTS stg;
CREATE TABLE IF NOT EXISTS stg.order_events (
    id bigserial PRIMARY KEY,
    object_id text NOT NULL,
    object_type text NOT NULL,
    sent_dttm timestamp,
    payload jsonb NOT NULL,
    event_hash text NOT NULL
);
ALTER TABLE stg.order_events DROP CONSTRAINT IF EXISTS order_events_event_hash_key;
CREATE TABLE IF NOT EXISTS stg.order_latest (
    object_id text NOT NULL,
    object_type text NOT NULL,
    event_hash text NOT NULL,
    PRIMARY KEY (object_type, object_id)
);
CREATE TABLE IF NOT EXISTS stg.outbox (
    id bigserial PRIMARY KEY,
    event_id bigint NOT NULL UNIQUE REFERENCES stg.order_events(id),
    object_id text NOT NULL,
    payload jsonb NOT NULL,
    published_at timestamptz
);
