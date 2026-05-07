CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text PRIMARY KEY,
    processed_at timestamp,
    event_type text,
    partition int,
    offset bigint,
    payload text
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    updated_at timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY,
    total_available_quantity bigint,
    total_reserved_quantity bigint,
    updated_at timestamp
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    updated_at timestamp,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    items_json text,
    updated_at timestamp
);
