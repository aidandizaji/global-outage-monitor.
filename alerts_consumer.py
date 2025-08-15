# alerts_consumer.py
# Listens to the "alerts" topic and prints alerts as they arrive.

from confluent_kafka import Consumer, KafkaException
import json, os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "alerts"

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "alerts-viewer",
    "auto.offset.reset": "earliest"
})
c.subscribe([TOPIC])

print("Watching for alerts… Ctrl+C to stop.")
try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        alert = json.loads(msg.value().decode("utf-8"))
        print(f"ALERT: {json.dumps(alert, indent=2)}")
except KeyboardInterrupt:
    pass
finally:
    c.close()
