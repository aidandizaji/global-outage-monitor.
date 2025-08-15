# consumer.py
# Reads "health_raw", maintains 30s rolling stats in Redis,
# and publishes alerts to "alerts" when thresholds trip.

from confluent_kafka import Consumer, KafkaException, Producer
import json, os, time, uuid
import redis
from collections import deque

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_IN = "health_raw"
TOPIC_ALERTS = "alerts"

# Redis for real-time counters
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# Kafka consumer
consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "health-check-group",
    "auto.offset.reset": "earliest"
})

# Kafka producer (to send alerts)
producer = Producer({"bootstrap.servers": BOOTSTRAP})

consumer.subscribe([TOPIC_IN])

WINDOW_SECONDS = 30
MIN_EVENTS = 50
UPTIME_THRESHOLD = 95.0

# We’ll keep 5s buckets in memory for a quick spike check
BUCKET_LEN = 5  # seconds
recent_err = deque(maxlen=2)  # [prev_5s_err, last_5s_err]
recent_err.extend([0, 0])
last_5s_bucket_start = int(time.time())

def record_event(region, is_error):
    ts_sec = int(time.time())

    # 1) Totals (Redis hash)
    r.hincrby("region_counts", region, 1)

    # 2) 30s rolling window (Redis sorted set of second-buckets containing ok/err JSON)
    key = f"region:{region}:sec"
    bucket_data = {"ok": 0, "err": 0}

    existing = r.zrangebyscore(key, ts_sec, ts_sec)
    if existing:
        bucket_data = json.loads(existing[0])

    if is_error:
        bucket_data["err"] += 1
    else:
        bucket_data["ok"] += 1

    r.zadd(key, {json.dumps(bucket_data): ts_sec})
    r.zremrangebyscore(key, 0, ts_sec - WINDOW_SECONDS)

def get_window_stats(region):
    ts_sec = int(time.time())
    key = f"region:{region}:sec"
    buckets = r.zrangebyscore(key, ts_sec - WINDOW_SECONDS + 1, ts_sec)
    total_ok = total_err = 0
    for b in buckets:
        data = json.loads(b)
        total_ok += data["ok"]
        total_err += data["err"]
    total = total_ok + total_err
    uptime = (total_ok / total * 100) if total > 0 else 100.0
    return total_ok, total_err, total

def publish_alert(region, uptime, total_ok, total_err, reason):
    alert = {
        "id": str(uuid.uuid4()),
        "region": region,
        "detected_at": int(time.time() * 1000),
        "window_sec": WINDOW_SECONDS,
        "uptime_pct": round(uptime, 2),
        "ok": total_ok,
        "err": total_err,
        "reason": reason,  # e.g., "uptime_below_threshold" or "error_spike"
        "thresholds": {
            "min_events": MIN_EVENTS,
            "uptime_threshold": UPTIME_THRESHOLD,
            "spike_ratio": 3.0,
            "spike_window_sec": BUCKET_LEN
        }
    }
    producer.produce(TOPIC_ALERTS, json.dumps(alert).encode("utf-8"))
    # fire-and-forget; flush occasionally
    producer.poll(0)

print(f"Listening on '{TOPIC_IN}' from {BOOTSTRAP} … Ctrl+C to stop.")
try:
    while True:
        msg = consumer.poll(1.0)
        now = int(time.time())

        # Rotate 5s error buckets
        if now - last_5s_bucket_start >= BUCKET_LEN:
            # shift: prev <- last, last <- 0
            recent_err.append(0)  # pushes, keeping maxlen=2
            last_5s_bucket_start = now

        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())

        event = json.loads(msg.value().decode("utf-8"))
        region = event.get("region", "unknown")
        status_code = event.get("status_code", 200)
        is_error = status_code >= 400

        # Update Redis rolling window
        record_event(region, is_error)

        # Update in-memory 5s error bucket
        if is_error:
            # recent_err[-1] is the "current last 5s" bucket
            recent_err[-1] = recent_err[-1] + 1

        # Compute 30s window stats
        ok, err, total = get_window_stats(region)
        uptime = (ok / total * 100) if total > 0 else 100.0

        # Condition 1: uptime below threshold with enough volume
        if total >= MIN_EVENTS and uptime < UPTIME_THRESHOLD:
            publish_alert(region, uptime, ok, err, reason="uptime_below_threshold")

        # Condition 2: simple error spike (last 5s >= 3x previous 5s) with a bit of volume
        if len(recent_err) == 2 and recent_err[-1] >= 3 * max(1, recent_err[0]) and (recent_err[-1] + recent_err[0]) >= 10:
            publish_alert(region, uptime, ok, err, reason="error_spike")

        # For demo: print every ~5s
        if now % 5 == 0:
            print(f"[{region}] 30s — OK:{ok} ERR:{err} total:{total} uptime:{uptime:.1f}%")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    producer.flush(2)
