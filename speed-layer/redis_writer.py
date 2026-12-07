import json
import redis
from kafka import KafkaConsumer
from kafka_config import BROKERS, TOPIC, consumer_kwargs

r = redis.Redis(host="localhost", port=6379, decode_responses=True)
TTL_MS = 3 * 3600 * 1000

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BROKERS,
    group_id="speed-storage",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m),
    **consumer_kwargs(),
)

print("Listening...")
for msg in consumer:
    e = msg.value
    cid, ts = e["stream_id"], e["timestamp"]

    p = r.pipeline()
    p.hset(f"car:{cid}", mapping={"speed": e["speed_kmh"], "ts": ts,
                                  "lat": e["latitude"], "lon": e["longitude"]})
    p.expire(f"car:{cid}", TTL_MS // 1000)
    p.geoadd("traffic:geo", (e["longitude"], e["latitude"], cid))
    p.zadd("traffic:by_time", {cid: ts})
    p.execute()

    # drop cars not seen for 3 hours from both indexes
    stale = r.zrangebyscore("traffic:by_time", 0, ts - TTL_MS)
    if stale:
        r.zrem("traffic:geo", *stale)
        r.zrem("traffic:by_time", *stale)

    print(f"stored {cid} speed={e['speed_kmh']}")