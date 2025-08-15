# ch_writer.py
# Reads from Kafka topic "health_raw" and batch-inserts into ClickHouse.

from confluent_kafka import Consumer, KafkaException
import json, os, time
from datetime import datetime, timezone
import requests

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "health_raw"
CH_URL = "http://localhost:8123"
BATCH_SIZE = 500           # flush to ClickHouse every 500 messages
FLUSH_SECONDS = 2          # or every 2 seconds, whichever comes first

def to_row(e: dict) -> dict:
    # Convert ts_unix_ms -> DateTime64(3) ISO string in UTC
    ts_ms = int(e.get("ts_unix_ms", int(time.time()*1000)))
    ts_iso = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return {
        "ts": ts_iso,
        "service_id": e.get("service_id", ""),
        "service_name": e.get("service_name", ""),
        "region": e.get("region", ""),
        "probe_id": e.get("probe_id", ""),
        "latency_ms": float(e.get("latency_ms", 0.0)),
        "status_code": int(e.get("status_code", 0)),
        "error_class": e.get("error_class", ""),
        "transport": e.get("transport", ""),
        "meta": json.dumps(e.get("meta", {})),
    }

def insert_batch(rows):
    if not rows:
        return
    # ClickHouse supports newline-delimited JSON rows (JSONEachRow)
    payload = "\n".join(json.dumps(r) for r in rows)
    r = requests.post(
        f"{CH_URL}/?query=INSERT%20INTO%20gom.checks%20FORMAT%20JSONEachRow",
        data=payload.encode("utf-8"),
        timeout=10,
    )
    r.raise_for_status()

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "clickhouse-writer",
    "auto.offset.reset": "earliest"
})
c.subscribe([TOPIC])

print("ClickHouse writer running… Ctrl+C to stop.")
buffer = []
last_flush = time.time()

try:
    while True:
        msg = c.poll(0.5)
        now = time.time()

        if msg is None:
            # time-based flush
            if buffer and (now - last_flush >= FLUSH_SECONDS):
                insert_batch(buffer)
                buffer.clear()
                last_flush = now
            continue

        if msg.error():
            raise KafkaException(msg.error())

        event = json.loads(msg.value().decode("utf-8"))
        buffer.append(to_row(event))

        # size-based flush
        if len(buffer) >= BATCH_SIZE:
            insert_batch(buffer)
            buffer.clear()
            last_flush = now

except KeyboardInterrupt:
    pass
finally:
    # final flush
    try:
        insert_batch(buffer)
    except Exception as e:
        print("Final flush failed:", e)
    c.close()
