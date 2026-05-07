## Пункт 1

```bash
docker compose up --build
```

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
echo '{\"event_id\":\"evt-1\",\"event_type\":\"PRODUCT_RECEIVED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":10}\"}' | \
kafka-avro-console-producer \
  --broker-list kafka:9092 \
  --topic warehouse-events \
  --property value.schema='{
    \"type\": \"record\",
    \"name\": \"WarehouseEventEnvelope\",
    \"fields\": [
      {\"name\": \"event_id\", \"type\": \"string\"},
      {\"name\": \"event_type\", \"type\": \"string\"},
      {\"name\": \"payload\", \"type\": \"string\"}
    ]
  }' \
  --property schema.registry.url=http://schema-registry:8081
"
```

Видим примерно такую строку `Processed evt-1 PRODUCT_RECEIVED offset=0`.

```bash
docker compose exec cassandra cqlsh -e "SELECT event_id, event_type, partition, offset FROM warehouse.processed_events WHERE event_id='evt-1';"
```

Возвращается строка с `evt-1` и `PRODUCT_RECEIVED`.

## Пункт 2

Смотри, есть ли таблицы:

```bash
docker compose exec cassandra cqlsh -e "DESCRIBE TABLE warehouse.inventory_by_product_zone;"
docker compose exec cassandra cqlsh -e "DESCRIBE TABLE warehouse.inventory_by_product;"
docker compose exec cassandra cqlsh -e "DESCRIBE TABLE warehouse.inventory_by_zone;"
```

```bash
docker compose exec cassandra cqlsh -e "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='p1' AND zone_id='z1';"
docker compose exec cassandra cqlsh -e "SELECT * FROM warehouse.inventory_by_product WHERE product_id='p1';"
docker compose exec cassandra cqlsh -e "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='z1';"
```

Пока что таблицы пустые.

## Пункт 3

Отправляем события разных типов:

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
cat <<EOF | kafka-avro-console-producer --broker-list kafka:9092 --topic warehouse-events --property value.schema='{\"type\":\"record\",\"name\":\"WarehouseEventEnvelope\",\"fields\":[{\"name\":\"event_id\",\"type\":\"string\"},{\"name\":\"event_type\",\"type\":\"string\"},{\"name\":\"payload\",\"type\":\"string\"}]}' --property schema.registry.url=http://schema-registry:8081
{\"event_id\":\"e1\",\"event_type\":\"PRODUCT_RECEIVED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":100}\"}
{\"event_id\":\"e2\",\"event_type\":\"PRODUCT_RESERVED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":30}\"}
{\"event_id\":\"e3\",\"event_type\":\"PRODUCT_RELEASED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":10}\"}
{\"event_id\":\"e4\",\"event_type\":\"PRODUCT_SHIPPED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":20}\"}
{\"event_id\":\"e5\",\"event_type\":\"PRODUCT_MOVED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"from_zone_id\\\":\\\"z1\\\",\\\"to_zone_id\\\":\\\"z2\\\",\\\"quantity\\\":15}\"}
{\"event_id\":\"e6\",\"event_type\":\"INVENTORY_COUNTED\",\"payload\":\"{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z2\\\",\\\"counted_quantity\\\":20}\"}
{\"event_id\":\"e7\",\"event_type\":\"ORDER_CREATED\",\"payload\":\"{\\\"order_id\\\":\\\"o1\\\",\\\"items\\\":[{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":5}]}\"}
{\"event_id\":\"e8\",\"event_type\":\"ORDER_COMPLETED\",\"payload\":\"{\\\"order_id\\\":\\\"o1\\\",\\\"items\\\":[{\\\"product_id\\\":\\\"p1\\\",\\\"zone_id\\\":\\\"z1\\\",\\\"quantity\\\":5}]}\"}
EOF
"
```

И проверяем состояние:

```bash
docker compose exec cassandra cqlsh -e "SELECT product_id, zone_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='p1';"
docker compose exec cassandra cqlsh -e "SELECT product_id, total_available_quantity, total_reserved_quantity FROM warehouse.inventory_by_product WHERE product_id='p1';"
docker compose exec cassandra cqlsh -e "SELECT zone_id, product_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id='z1';"
docker compose exec cassandra cqlsh -e "SELECT zone_id, product_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id='z2';"
```

Возвращается строка `o1 | COMPLETED`:

```bash
docker compose exec cassandra cqlsh -e "SELECT order_id, status FROM warehouse.orders_by_id WHERE order_id='o1';"
```

## Пункт 4

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
echo '{\"event_id\":\"dup-test-1\",\"event_type\":\"PRODUCT_RECEIVED\",\"payload\":\"{\\\"product_id\\\":\\\"p99\\\",\\\"zone_id\\\":\\\"z99\\\",\\\"quantity\\\":777}\"}' | \
kafka-avro-console-producer \
  --broker-list kafka:9092 \
  --topic warehouse-events \
  --property value.schema='{\"type\":\"record\",\"name\":\"WarehouseEventEnvelope\",\"fields\":[{\"name\":\"event_id\",\"type\":\"string\"},{\"name\":\"event_type\",\"type\":\"string\"},{\"name\":\"payload\",\"type\":\"string\"}]}' \
  --property schema.registry.url=http://schema-registry:8081
"
```

```bash
docker compose exec cassandra cqlsh -e "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='p99' AND zone_id='z99';"
```

 В таблице inventory_by_product_zone появилась строка с `available_quantity = 777`.

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
echo '{\"event_id\":\"dup-test-1\",\"event_type\":\"PRODUCT_RECEIVED\",\"payload\":\"{\\\"product_id\\\":\\\"p99\\\",\\\"zone_id\\\":\\\"z99\\\",\\\"quantity\\\":777}\"}' | \
kafka-avro-console-producer \
  --broker-list kafka:9092 \
  --topic warehouse-events \
  --property value.schema='{\"type\":\"record\",\"name\":\"WarehouseEventEnvelope\",\"fields\":[{\"name\":\"event_id\",\"type\":\"string\"},{\"name\":\"event_type\",\"type\":\"string\"},{\"name\":\"payload\",\"type\":\"string\"}]}' \
  --property schema.registry.url=http://schema-registry:8081
"
```

```bash
docker compose exec cassandra cqlsh -e "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='p99' AND zone_id='z99';"
```

* Лог содержит Duplicate event_id=dup-test-1, skipped.
* Значение available_quantity осталось 777 (не увеличилось и не изменилось).

## Пункт 5

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
echo '{\"event_id\":\"batch-test-1\",\"event_type\":\"PRODUCT_RECEIVED\",\"payload\":\"{\\\"product_id\\\":\\\"p_batch\\\",\\\"zone_id\\\":\\\"z_batch\\\",\\\"quantity\\\":100}\"}' | \
kafka-avro-console-producer \
  --broker-list kafka:9092 \
  --topic warehouse-events \
  --property value.schema='{\"type\":\"record\",\"name\":\"WarehouseEventEnvelope\",\"fields\":[{\"name\":\"event_id\",\"type\":\"string\"},{\"name\":\"event_type\",\"type\":\"string\"},{\"name\":\"payload\",\"type\":\"string\"}]}' \
  --property schema.registry.url=http://schema-registry:8081
"
```

```bash
docker compose exec cassandra cqlsh -e "SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='p_batch' AND zone_id='z_batch';"
docker compose exec cassandra cqlsh -e "SELECT total_available_quantity, total_reserved_quantity FROM warehouse.inventory_by_product WHERE product_id='p_batch';"
docker compose exec cassandra cqlsh -e "SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id='z_batch' AND product_id='p_batch';"
```

`available_quantity` равен 100 везде.

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
echo '{\"event_id\":\"batch-test-2\",\"event_type\":\"PRODUCT_MOVED\",\"payload\":\"{\\\"product_id\\\":\\\"p_batch\\\",\\\"from_zone_id\\\":\\\"z_batch\\\",\\\"to_zone_id\\\":\\\"z_batch2\\\",\\\"quantity\\\":30}\"}' | \
kafka-avro-console-producer \
  --broker-list kafka:9092 \
  --topic warehouse-events \
  --property value.schema='{\"type\":\"record\",\"name\":\"WarehouseEventEnvelope\",\"fields\":[{\"name\":\"event_id\",\"type\":\"string\"},{\"name\":\"event_type\",\"type\":\"string\"},{\"name\":\"payload\",\"type\":\"string\"}]}' \
  --property schema.registry.url=http://schema-registry:8081
"
```

```bash
docker compose exec cassandra cqlsh -e "SELECT zone_id, available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='p_batch';"
```
z_batch: 70 (available_quantity)
z_batch2: 30 (available_quantity)

```bash
docker compose exec cassandra cqlsh -e "SELECT total_available_quantity FROM warehouse.inventory_by_product WHERE product_id='p_batch';"
```

total_available_quantity = 100

```bash
docker compose exec cassandra cqlsh -e "SELECT product_id, available_quantity FROM warehouse.inventory_by_zone WHERE zone_id IN ('z_batch','z_batch2');"
```

p_batch: 70 (available_quantity)
p_batch: 30 (available_quantity)

```bash
docker run --rm --network 6_default -it confluentinc/cp-schema-registry:7.6.1 bash -c "
echo '{\"event_id\":\"batch-test-3\",\"event_type\":\"ORDER_CREATED\",\"payload\":\"{\\\"order_id\\\":\\\"o_batch\\\",\\\"items\\\":[{\\\"product_id\\\":\\\"p_batch\\\",\\\"zone_id\\\":\\\"z_batch\\\",\\\"quantity\\\":10}]}\"}' | \
kafka-avro-console-producer \
  --broker-list kafka:9092 \
  --topic warehouse-events \
  --property value.schema='{\"type\":\"record\",\"name\":\"WarehouseEventEnvelope\",\"fields\":[{\"name\":\"event_id\",\"type\":\"string\"},{\"name\":\"event_type\",\"type\":\"string\"},{\"name\":\"payload\",\"type\":\"string\"}]}' \
  --property schema.registry.url=http://schema-registry:8081
"
```

```bash
docker compose exec cassandra cqlsh -e "SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='p_batch' AND zone_id='z_batch';"
```

available_quantity: 60
reserved_quantity: 10

```bash
docker compose exec cassandra cqlsh -e "SELECT total_available_quantity, total_reserved_quantity FROM warehouse.inventory_by_product WHERE product_id='p_batch';"
```

total_available_quantity: 90
total_reserved_quantity: 10

```bash
docker compose exec cassandra cqlsh -e "SELECT status FROM warehouse.orders_by_id WHERE order_id='o_batch';"
```

status: CREATED