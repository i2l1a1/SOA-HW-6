import json
import logging
import os
import time
from datetime import datetime, timezone

from cassandra.cluster import Cluster
from cassandra.query import BatchStatement
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("warehouse-consumer")


def wait_for_cassandra(hosts):
    while True:
        try:
            cluster = Cluster(hosts)
            session = cluster.connect()
            session.execute("SELECT release_version FROM system.local")
            session.shutdown()
            logger.info("Cassandra connection established")
            return cluster
        except Exception as exc:
            logger.info("Waiting for Cassandra: %s", exc)
            time.sleep(3)


def wait_for_keyspace(cluster, keyspace: str):
    while True:
        try:
            session = cluster.connect(keyspace)
            return session
        except Exception as exc:
            logger.info("Waiting for keyspace %s: %s", keyspace, exc)
            time.sleep(2)


def wait_for_statement(session, query: str):
    while True:
        try:
            return session.prepare(query)
        except Exception as exc:
            logger.info("Waiting for migrated tables: %s", exc)
            time.sleep(2)


def wait_for_kafka(bootstrap_servers, topic, group_id):
    while True:
        try:
            consumer = Consumer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "group.id": group_id,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                }
            )
            consumer.subscribe([topic])
            logger.info("Kafka connection established")
            return consumer
        except Exception as exc:
            logger.info("Waiting for Kafka: %s", exc)
            time.sleep(3)


def wait_for_avro_deserializer(schema_registry_url: str) -> AvroDeserializer:
    schema_str = """
    {
      "type": "record",
      "name": "WarehouseEventEnvelope",
      "namespace": "warehouse.events",
      "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "event_type", "type": "string"},
        {"name": "payload", "type": "string"}
      ]
    }
    """
    while True:
        try:
            client = SchemaRegistryClient({"url": schema_registry_url})
            deserializer = AvroDeserializer(client, schema_str=schema_str)
            logger.info("Schema Registry connection established")
            return deserializer
        except Exception as exc:
            logger.info("Waiting for Schema Registry: %s", exc)
            time.sleep(3)


def get_required_str(data, field): return str(data[field]) if data.get(field) else None
def get_required_positive_int(data, field): v = int(data[field]); return v if v > 0 else None
def get_event_id(event): return get_required_str(event, "event_id")
def get_event_type(event): return get_required_str(event, "event_type")


def load_full_inventory(session, product_id, zone_id):
    row_pz = session.execute(
        "SELECT available_quantity, reserved_quantity FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s",
        (product_id, zone_id)).one()
    avail_pz, res_pz = (row_pz.available_quantity or 0, row_pz.reserved_quantity or 0) if row_pz else (0, 0)

    row_p = session.execute(
        "SELECT total_available_quantity, total_reserved_quantity FROM inventory_by_product WHERE product_id=%s",
        (product_id,)).one()
    total_avail, total_res = (row_p.total_available_quantity or 0, row_p.total_reserved_quantity or 0) if row_p else (0, 0)

    row_z = session.execute(
        "SELECT available_quantity, reserved_quantity FROM inventory_by_zone WHERE zone_id=%s AND product_id=%s",
        (zone_id, product_id)).one()
    zone_avail, zone_res = (row_z.available_quantity or 0, row_z.reserved_quantity or 0) if row_z else (0, 0)

    return avail_pz, res_pz, total_avail, total_res, zone_avail, zone_res


def atomic_update(session, product_id, zone_id, delta_avail, delta_res):
    avail_pz, res_pz, total_avail, total_res, zone_avail, zone_res = load_full_inventory(session, product_id, zone_id)
    new_avail_pz = avail_pz + delta_avail
    new_res_pz = res_pz + delta_res
    new_total_avail = total_avail + delta_avail
    new_total_res = total_res + delta_res
    new_zone_avail = zone_avail + delta_avail
    new_zone_res = zone_res + delta_res
    if new_avail_pz < 0 or new_res_pz < 0 or new_total_avail < 0 or new_total_res < 0 or new_zone_avail < 0 or new_zone_res < 0:
        raise ValueError("Negative inventory")

    now = datetime.now(timezone.utc)
    batch = BatchStatement()
    batch.add("UPDATE inventory_by_product_zone SET available_quantity=%s, reserved_quantity=%s, updated_at=%s WHERE product_id=%s AND zone_id=%s",
              (new_avail_pz, new_res_pz, now, product_id, zone_id))
    batch.add("UPDATE inventory_by_product SET total_available_quantity=%s, total_reserved_quantity=%s, updated_at=%s WHERE product_id=%s",
              (new_total_avail, new_total_res, now, product_id))
    batch.add("UPDATE inventory_by_zone SET available_quantity=%s, reserved_quantity=%s, updated_at=%s WHERE zone_id=%s AND product_id=%s",
              (new_zone_avail, new_zone_res, now, zone_id, product_id))
    session.execute(batch)


def apply_event(session, event):
    etype = get_event_type(event)
    now = datetime.now(timezone.utc)

    if etype in ("PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED"):
        pid = get_required_str(event, "product_id")
        zid = get_required_str(event, "zone_id")
        qty = get_required_positive_int(event, "quantity")
        if etype == "PRODUCT_RECEIVED":
            delta_avail, delta_res = qty, 0
        elif etype == "PRODUCT_SHIPPED":
            delta_avail, delta_res = -qty, 0
        elif etype == "PRODUCT_RESERVED":
            delta_avail, delta_res = -qty, qty
        else:
            delta_avail, delta_res = qty, -qty
        atomic_update(session, pid, zid, delta_avail, delta_res)

    elif etype == "PRODUCT_MOVED":
        pid = get_required_str(event, "product_id")
        from_z = get_required_str(event, "from_zone_id")
        to_z = get_required_str(event, "to_zone_id")
        qty = get_required_positive_int(event, "quantity")

        avail_from, _, _, _, zone_avail_from, _ = load_full_inventory(session, pid, from_z)
        avail_to, _, _, _, zone_avail_to, _ = load_full_inventory(session, pid, to_z)
        new_from = avail_from - qty
        new_to = avail_to + qty
        if new_from < 0:
            raise ValueError("Not enough in source zone")
        batch = BatchStatement()
        batch.add("UPDATE inventory_by_product_zone SET available_quantity=%s, updated_at=%s WHERE product_id=%s AND zone_id=%s",
                  (new_from, now, pid, from_z))
        batch.add("UPDATE inventory_by_zone SET available_quantity=%s, updated_at=%s WHERE zone_id=%s AND product_id=%s",
                  (new_from, now, from_z, pid))
        batch.add("UPDATE inventory_by_product_zone SET available_quantity=%s, updated_at=%s WHERE product_id=%s AND zone_id=%s",
                  (new_to, now, pid, to_z))
        batch.add("UPDATE inventory_by_zone SET available_quantity=%s, updated_at=%s WHERE zone_id=%s AND product_id=%s",
                  (new_to, now, to_z, pid))
        session.execute(batch)

    elif etype == "INVENTORY_COUNTED":
        pid = get_required_str(event, "product_id")
        zid = get_required_str(event, "zone_id")
        counted = get_required_positive_int(event, "counted_quantity")
        avail_pz, res_pz, total_avail, _, zone_avail, _ = load_full_inventory(session, pid, zid)
        delta = counted - avail_pz
        if delta == 0:
            return
        new_total_avail = total_avail + delta
        new_zone_avail = zone_avail + delta
        batch = BatchStatement()
        batch.add("UPDATE inventory_by_product_zone SET available_quantity=%s, updated_at=%s WHERE product_id=%s AND zone_id=%s",
                  (counted, now, pid, zid))
        batch.add("UPDATE inventory_by_product SET total_available_quantity=%s, updated_at=%s WHERE product_id=%s",
                  (new_total_avail, now, pid))
        batch.add("UPDATE inventory_by_zone SET available_quantity=%s, updated_at=%s WHERE zone_id=%s AND product_id=%s",
                  (new_zone_avail, now, zid, pid))
        session.execute(batch)

    elif etype == "ORDER_CREATED":
        order_id = get_required_str(event, "order_id")
        if session.execute("SELECT order_id FROM orders_by_id WHERE order_id=%s", (order_id,)).one():
            logger.warning(f"Order {order_id} already exists, skipping")
            return
        items = event.get("items", [])
        if not items:
            raise ValueError("items required")
        batch = BatchStatement()
        for it in items:
            pid = get_required_str(it, "product_id")
            zid = get_required_str(it, "zone_id")
            qty = get_required_positive_int(it, "quantity")
            avail_pz, res_pz, total_avail, total_res, zone_avail, zone_res = load_full_inventory(session, pid, zid)
            if avail_pz - qty < 0:
                raise ValueError("Insufficient stock")
            batch.add("UPDATE inventory_by_product_zone SET available_quantity=%s, reserved_quantity=%s, updated_at=%s WHERE product_id=%s AND zone_id=%s",
                      (avail_pz - qty, res_pz + qty, now, pid, zid))
            batch.add("UPDATE inventory_by_product SET total_available_quantity=%s, total_reserved_quantity=%s, updated_at=%s WHERE product_id=%s",
                      (total_avail - qty, total_res + qty, now, pid))
            batch.add("UPDATE inventory_by_zone SET available_quantity=%s, reserved_quantity=%s, updated_at=%s WHERE zone_id=%s AND product_id=%s",
                      (zone_avail - qty, zone_res + qty, now, zid, pid))
        batch.add("INSERT INTO orders_by_id (order_id, status, items_json, updated_at) VALUES (%s, %s, %s, %s)",
                  (order_id, "CREATED", json.dumps(items), now))
        session.execute(batch)

    elif etype == "ORDER_COMPLETED":
        order_id = get_required_str(event, "order_id")
        row = session.execute("SELECT status FROM orders_by_id WHERE order_id=%s", (order_id,)).one()
        if not row or row.status == "COMPLETED":
            logger.warning("Order %s not found or already completed", order_id)
            return
        items = event.get("items", [])
        if not items:
            raise ValueError("items required")
        batch = BatchStatement()
        for it in items:
            pid = get_required_str(it, "product_id")
            zid = get_required_str(it, "zone_id")
            qty = get_required_positive_int(it, "quantity")
            _, res_pz, _, total_res, _, zone_res = load_full_inventory(session, pid, zid)
            if res_pz - qty < 0:
                raise ValueError("Not enough reserved")
            batch.add("UPDATE inventory_by_product_zone SET reserved_quantity=%s, updated_at=%s WHERE product_id=%s AND zone_id=%s",
                      (res_pz - qty, now, pid, zid))
            batch.add("UPDATE inventory_by_product SET total_reserved_quantity=%s, updated_at=%s WHERE product_id=%s",
                      (total_res - qty, now, pid))
            batch.add("UPDATE inventory_by_zone SET reserved_quantity=%s, updated_at=%s WHERE zone_id=%s AND product_id=%s",
                      (zone_res - qty, now, zid, pid))
        batch.add("UPDATE orders_by_id SET status=%s, updated_at=%s WHERE order_id=%s",
                  ("COMPLETED", now, order_id))
        session.execute(batch)

    else:
        raise ValueError(f"Unknown event type: {etype}")


def main():
    cfg = {k: os.getenv(k, d) for k, d in [
        ("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        ("KAFKA_TOPIC", "warehouse-events"),
        ("KAFKA_GROUP_ID", "warehouse-state-consumer"),
        ("CASSANDRA_HOSTS", "cassandra"),
        ("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
    ]}
    cluster = wait_for_cassandra(cfg["CASSANDRA_HOSTS"].split(","))
    session = wait_for_keyspace(cluster, "warehouse")

    insert_stmt = wait_for_statement(
        session,
        "INSERT INTO processed_events (event_id, processed_at, event_type, partition, offset, payload) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS",
    )

    consumer = wait_for_kafka(cfg["KAFKA_BOOTSTRAP_SERVERS"], cfg["KAFKA_TOPIC"], cfg["KAFKA_GROUP_ID"])
    avro_deserializer = wait_for_avro_deserializer(cfg["SCHEMA_REGISTRY_URL"])
    logger.info("Consumer started")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.error("Kafka error: %s", msg.error())
            continue

        try:
            envelope = avro_deserializer(
                msg.value(), SerializationContext(cfg["KAFKA_TOPIC"], MessageField.VALUE)
            )
            if envelope is None:
                raise ValueError("Decoded Avro envelope is empty")

            payload_str = get_required_str(envelope, "payload")
            payload_obj = json.loads(payload_str)
            if not isinstance(payload_obj, dict):
                raise ValueError("payload must be a JSON object")

            event = dict(payload_obj)
            event["event_id"] = get_required_str(envelope, "event_id")
            event["event_type"] = get_required_str(envelope, "event_type")

            eid = get_event_id(event)
            etype = get_event_type(event)
            now = datetime.now(timezone.utc)

            partition = msg.partition()
            offset = msg.offset()
            res = session.execute(
                insert_stmt, (eid, now, etype, partition, offset, json.dumps(event))
            )
            if res.one().applied:
                apply_event(session, event)
                logger.info(
                    "Processed event_id=%s event_type=%s offset=%s partition=%s",
                    eid,
                    etype,
                    offset,
                    partition,
                )
            else:
                logger.info("Duplicate %s skipped", eid)
            consumer.commit(message=msg, asynchronous=False)
        except Exception as e:
            logger.exception("Error processing offset %s: %s", msg.offset() if msg else "?", e)


if __name__ == "__main__":
    main()