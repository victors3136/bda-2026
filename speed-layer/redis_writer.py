
import json
import redis

from datetime import datetime, timezone
from kafka import KafkaConsumer

from kafka_config import BROKERS, TOPIC, consumer_kwargs

# Redis connection
r = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

TTL_SECONDS = 3 * 3600
MAX_RECENT_EVENTS = 1000

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BROKERS,
    group_id="speed-storage",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m),
    **consumer_kwargs(),
)

print("Listening for traffic events...")

for msg in consumer:
    e = msg.value

    cid = e["stream_id"]
    ts = int(e["timestamp"])
    speed = int(e["speed_kmh"])

    # Convert timestamp from milliseconds to ISO 8601
    occurred_at = datetime.fromtimestamp(
        ts / 1000,
        tz=timezone.utc
    ).isoformat()

    # Determine traffic severity
    severity = (
        "high" if speed < 20
        else "medium" if speed < 35
        else "low"
    )

    # Build dashboard-compatible event
    event = {
        "event_id": cid,
        "road_name": e.get("road_name", "Unknown road"),
        "event_type": (
            "congestion" if speed < 35
            else "traffic_update"
        ),
        "severity": severity,
        "occurred_at": occurred_at,
        "latitude": e["latitude"],
        "longitude": e["longitude"],
        "description": f"Traffic moving at {speed} km/h"
    }

    p = r.pipeline()

    # 1. Store latest vehicle state
    p.hset(
        f"car:{cid}",
        mapping={
            "speed": speed,
            "ts": ts,
            "lat": e["latitude"],
            "lon": e["longitude"]
        }
    )

    p.expire(f"car:{cid}", TTL_SECONDS)

    # 2. Geographic index
    p.geoadd(
        "traffic:geo",
        (e["longitude"], e["latitude"], cid)
    )

    # 3. Timestamp index
    p.zadd("traffic:by_time", {cid: ts})

    # 4. Recent events for frontend
    p.lpush(
        "traffic:events:recent",
        json.dumps(event)
    )

    p.ltrim(
        "traffic:events:recent",
        0,
        MAX_RECENT_EVENTS - 1
    )

    p.expire(
        "traffic:events:recent",
        TTL_SECONDS
    )

    p.execute()

    # Remove stale vehicles from geographic indexes
    stale = r.zrangebyscore(
        "traffic:by_time",
        0,
        ts - TTL_SECONDS * 1000
    )

    if stale:
        p = r.pipeline()
        p.zrem("traffic:geo", *stale)
        p.zrem("traffic:by_time", *stale)
        p.execute()

    print(
        f"Stored {cid}: speed={speed} km/h, "
        f"severity={severity}"
    )