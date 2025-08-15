# producer.py
# Purpose: send fake health-check events into the Kafka topic "health_raw".

from confluent_kafka import Producer
from faker import Faker
import json, time, random, os

# Where to find Kafka from your Mac (Docker mapped redpanda:9092 -> localhost:9092)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "health_raw"

# 1) Create the producer (like opening a connection to the mailbox center)
producer = Producer({"bootstrap.servers": BOOTSTRAP})

fake = Faker()
print(f"Producing to {BOOTSTRAP} on topic '{TOPIC}'. Ctrl+C to stop.")

i = 0
while True:
    # 2) Build one fake event (this is the payload we’ll send)
    event = {
        "service_id": f"svc-{i % 25}",  # few repeating services for realism
        "service_name": "demo-service",
        "region": random.choice(["us-east-1", "eu-west-1", "ap-south-1"]),
        "probe_id": f"probe-{random.randint(1,5)}",
        "ts_unix_ms": int(time.time() * 1000),
        "latency_ms": round(random.uniform(10, 500), 2),
        "status_code": random.choice([200, 200, 200, 500, 502]),
        "error_class": random.choice(["", "", "", "timeout", "tls_err", "dns_err"]),
        "transport": random.choice(["http", "ws"]),
        "meta": {"source": "local-sim"}
    }

    # 3) Drop the message into the topic (Kafka handles batching efficiently)
    producer.produce(TOPIC, json.dumps(event).encode("utf-8"))

    # 4) Occasionally flush to push any buffered messages
    if i % 50 == 0:
        producer.flush(2)  # wait up to 2s to deliver buffered messages

    # 5) Print every 10th message so your terminal isn’t spammed
    if i % 10 == 0:
        print("Sent:", event)

    time.sleep(0.1)  # ~10 messages/sec; we’ll crank this later
    i += 1
