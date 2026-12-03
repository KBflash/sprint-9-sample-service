-- Изолированный локальный прототип, не DDL из урока.
CREATE SCHEMA IF NOT EXISTS cdm_prototype;
CREATE TABLE IF NOT EXISTS cdm_prototype.order_state (
    order_id text PRIMARY KEY,
    contribution jsonb
);
CREATE TABLE IF NOT EXISTS cdm_prototype.product_counter (
    user_id text NOT NULL,
    product_id text NOT NULL,
    order_cnt integer NOT NULL CHECK (order_cnt > 0),
    PRIMARY KEY (user_id, product_id)
);
CREATE TABLE IF NOT EXISTS cdm_prototype.category_counter (
    user_id text NOT NULL,
    category_name text NOT NULL,
    order_cnt integer NOT NULL CHECK (order_cnt > 0),
    PRIMARY KEY (user_id, category_name)
);
