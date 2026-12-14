import json
import os
import time

import requests
from kafka import KafkaConsumer

BROKERS = os.environ["KAFKA_BROKERS"].split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "cluj-traffic-events")
INGEST_URL = os.getenv("INGEST_URL", "http://localhost:8001/api/traffic/ingest")

# Starts from the oldest retained event (24 h) the first time, then resumes from the committed offset.
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BROKERS,
    group_id="batch-ingestion",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m),
)

print(f"Forwarding {TOPIC} -> {INGEST_URL}", flush=True)

while True:
    polled = consumer.poll(timeout_ms=5000, max_records=1000)
    events = [m.value for messages in polled.values() for m in messages]
    if not events:
        continue
    while True:
        try:
            requests.post(INGEST_URL, json=events, timeout=60).raise_for_status()
            break
        except requests.RequestException as e:
            print(f"Ingest failed, retrying in 5 s: {e}", flush=True)
            time.sleep(5)
    consumer.commit()
    print(f"Forwarded {len(events)} events", flush=True)
