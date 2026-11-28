from confluent_kafka import Consumer, TopicPartition

TOPIC = "commercepulse.web.events.raw"

EXPECTED = {
    0: 336440,
    1: 336577,
    2: 336983
}

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "commercepulse-airflow-verification",
    "enable.auto.commit": False,
    "allow.auto.create.topics": False
})

try:
    metadata = consumer.list_topics(TOPIC, timeout=15)
    topic = metadata.topics[TOPIC]

    if topic.error is not None:
        raise RuntimeError(str(topic.error))

    if set(topic.partitions) != set(EXPECTED):
        raise RuntimeError("Unexpected Kafka partitions")

    total = 0

    for partition, expected in EXPECTED.items():

        low, high = consumer.get_watermark_offsets(
            TopicPartition(TOPIC, partition),
            timeout=15,
            cached=False
        )

        print(
            f"Partition={partition}, "
            f"Start={low}, End={high}"
        )

        if low != 0 or high != expected:
            raise RuntimeError(
                "Kafka baseline changed. "
                "Manual reconciliation required."
            )

        total += high - low

    print("Verified Kafka offset span:", total)
    print("KAFKA BASELINE VALIDATION PASSED")

finally:
    consumer.close()
