-- Рабочая схема проекта. Имена и ограничения следует сверить с DDL урока,
-- когда продолжение урока станет доступно.
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS cdm;

CREATE TABLE IF NOT EXISTS dds.h_user (id text PRIMARY KEY, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.h_restaurant (id text PRIMARY KEY, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.h_product (id text PRIMARY KEY, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.h_category (id text PRIMARY KEY, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.h_order (id text PRIMARY KEY, loaded_at timestamptz NOT NULL DEFAULT now());
ALTER TABLE dds.h_order ADD COLUMN IF NOT EXISTS order_dt timestamp;

CREATE TABLE IF NOT EXISTS dds.l_order_user (order_id text REFERENCES dds.h_order, user_id text REFERENCES dds.h_user, loaded_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (order_id,user_id));
CREATE TABLE IF NOT EXISTS dds.l_order_product (order_id text REFERENCES dds.h_order, product_id text REFERENCES dds.h_product, loaded_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (order_id,product_id));
CREATE TABLE IF NOT EXISTS dds.l_product_category (product_id text REFERENCES dds.h_product, category_id text REFERENCES dds.h_category, loaded_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (product_id,category_id));
CREATE TABLE IF NOT EXISTS dds.l_product_restaurant (product_id text REFERENCES dds.h_product, restaurant_id text REFERENCES dds.h_restaurant, loaded_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (product_id,restaurant_id));

CREATE TABLE IF NOT EXISTS dds.s_user_names (user_id text REFERENCES dds.h_user, name text, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.s_restaurant_names (restaurant_id text REFERENCES dds.h_restaurant, name text, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.s_product_names (product_id text REFERENCES dds.h_product, name text, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.s_order_status (order_id text REFERENCES dds.h_order, status text NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS dds.s_order_cost (order_id text REFERENCES dds.h_order, cost numeric, payment numeric, loaded_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS dds.order_revision (order_id text PRIMARY KEY, payload_hash text NOT NULL, version bigint NOT NULL);
CREATE TABLE IF NOT EXISTS dds.outbox (id bigserial PRIMARY KEY, order_id text NOT NULL, version bigint NOT NULL, payload jsonb NOT NULL, published_at timestamptz, UNIQUE(order_id,version));
CREATE TABLE IF NOT EXISTS cdm.order_state (order_id text PRIMARY KEY, version bigint NOT NULL, contribution jsonb);
CREATE TABLE IF NOT EXISTS cdm.user_product_counters (user_id text NOT NULL, product_id text NOT NULL, order_cnt integer NOT NULL CHECK (order_cnt > 0), PRIMARY KEY (user_id,product_id));
CREATE TABLE IF NOT EXISTS cdm.user_category_counters (user_id text NOT NULL, category_id text NOT NULL, order_cnt integer NOT NULL CHECK (order_cnt > 0), PRIMARY KEY (user_id,category_id));
ALTER TABLE cdm.user_product_counters ADD COLUMN IF NOT EXISTS product_name text;
ALTER TABLE cdm.user_category_counters ADD COLUMN IF NOT EXISTS category_name text;
