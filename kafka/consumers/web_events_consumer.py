import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "commercepulse-validation",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["commercepulse.web.events.raw"])

received = 0
MAX_EVENTS = 10

print("Waiting for Kafka events...\n")

try:
    while received < MAX_EVENTS:

        msg = consumer.poll(10.0)

        if msg is None:
            print("No more messages received.")
            break

        if msg.error():
            raise RuntimeError(str(msg.error()))

        event = json.loads(msg.value().decode("utf-8"))

        received += 1

        print("Event number:", received)
        print("Partition:", msg.partition())
        print("Offset:", msg.offset())
        print("Event:", event)
        print("-" * 50)

finally:
    consumer.close()

print("Total events received:", received)
