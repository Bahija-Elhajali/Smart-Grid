import os
from kafka import KafkaConsumer

server = os.getenv("KAFKA_SERVER", "localhost:9092")
topic = os.getenv("KAFKA_TOPIC", "releves-final")

consumer = KafkaConsumer(
    bootstrap_servers=server,
    request_timeout_ms=10000,
    api_version_auto_timeout_ms=10000,
    enable_auto_commit=False,
    group_id=None
)

try:
    print("KAFKA_SERVER =", server)
    print("KAFKA_TOPIC =", topic)

    topics = consumer.topics()

    if topic not in topics:
        raise RuntimeError(f"Topic not found: {topic}")

    partitions = consumer.partitions_for_topic(topic)

    if not partitions:
        raise RuntimeError("No partitions found")

    print("PARTITIONS =", sorted(partitions))
    print("PARTITION_COUNT =", len(partitions))
    print("KAFKA_CONNECTION_OK")

finally:
    consumer.close()
