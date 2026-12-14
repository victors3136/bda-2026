"""Redis access for the speed layer.

All Redis reads/writes live here as plain-Python functions (no Spark imports)
so they can be unit tested with fakeredis. `spark_processor.py` converts each
micro-batch to a list of dicts and hands it to these functions.

Redis contract (see README-speed-layer.md, section 7):
  traffic:segment:{segment_id}   hash, latest aggregate for a road segment
  traffic:segments:updated       sorted set, segment_id scored by update time (epoch s)
  traffic:events:recent          list of JSON congestion events, newest first
"""
import json
import os
import time
from datetime import datetime, timezone

import redis

SEGMENT_KEY_PREFIX = "traffic:segment:"
SEGMENT_INDEX_KEY = "traffic:segments:updated"
EVENTS_KEY = "traffic:events:recent"

MAX_RECENT_EVENTS = 1000
CONGESTION_BELOW_KMH = 35   # same thresholds as the frontend / redis_writer.py
HEAVY_BELOW_KMH = 20


def get_client() -> redis.Redis:
    """REDIS_URL wins, otherwise REDIS_HOST/REDIS_PORT/REDIS_DB (same as frontend/app.py)."""
    url = os.getenv("REDIS_URL", "").strip()
    if url:
        return redis.Redis.from_url(url, decode_responses=True)
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        db=int(os.getenv("REDIS_DB", "0")),
        decode_responses=True,
    )


def segment_ttl() -> int:
    return int(os.getenv("REDIS_TTL_SECONDS", "1800"))


def events_ttl() -> int:
    # The frontend README promises up to three hours of recent events.
    return int(os.getenv("REDIS_EVENTS_TTL_SECONDS", "10800"))


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


# --------------------------------------------------------------------------
# Segment aggregates
# --------------------------------------------------------------------------

def select_current_windows(rows, window_s: int = 300, slide_s: int = 60):
    """Reduce a micro-batch to one row per segment.

    With a 5 min / 1 min sliding window, one new event touches 5 windows, so a
    batch holds up to 5 rows per segment. The window with the largest end only
    covers the newest minute; the one we want is the trailing full window
    (the latest window that already spans window_s of history). That is the
    window ending `window_s - slide_s` before the newest window end in the batch.
    If a segment has no window at or before that point, its earliest window is used.
    """
    if not rows:
        return []
    cutoff = max(r["window_end_ms"] for r in rows) - (window_s - slide_s) * 1000
    best = {}
    for r in rows:
        seg = r["segment_id"]
        cur = best.get(seg)
        if cur is None:
            best[seg] = r
            continue
        r_ok, cur_ok = r["window_end_ms"] <= cutoff, cur["window_end_ms"] <= cutoff
        if r_ok and cur_ok:
            if r["window_end_ms"] > cur["window_end_ms"]:
                best[seg] = r
        elif r_ok:
            best[seg] = r
        elif not cur_ok and r["window_end_ms"] < cur["window_end_ms"]:
            best[seg] = r
    return list(best.values())


def _segment_hash(r: dict, now_s: int) -> dict:
    avg = float(r["average_speed_kmh"])
    data = {
        "segment_id": r["segment_id"],
        "average_speed_kmh": avg,
        "vehicle_count": int(r["vehicle_count"]),
        "window_start": _iso(r["window_start_ms"]),
        "window_end": _iso(r["window_end_ms"]),
        "window_end_ms": int(r["window_end_ms"]),
        "updated_at": now_s,
    }
    # Optional enrichment; HSET rejects None, so only add what we have.
    for k in ("latitude", "longitude", "road_name", "highway", "free_flow_kmh"):
        if r.get(k) not in (None, ""):
            data[k] = r[k]
    free = r.get("free_flow_kmh")
    if free:
        data["congestion_ratio"] = round(min(avg / float(free), 1.0), 2)
    return data


def write_segments(client, rows, ttl=None, window_s=300, slide_s=60, now_s=None) -> int:
    """Write the current aggregate of each segment. Returns number of segments written.

    Never lets an older window overwrite a newer one already in Redis.
    """
    ttl = segment_ttl() if ttl is None else ttl
    now_s = int(time.time()) if now_s is None else int(now_s)
    chosen = select_current_windows(rows, window_s, slide_s)
    if not chosen:
        return 0

    read = client.pipeline()
    for r in chosen:
        read.hget(SEGMENT_KEY_PREFIX + r["segment_id"], "window_end_ms")
    existing = read.execute()

    write = client.pipeline()
    written = 0
    for r, cur in zip(chosen, existing):
        if cur is not None and int(float(cur)) > r["window_end_ms"]:
            continue
        key = SEGMENT_KEY_PREFIX + r["segment_id"]
        write.hset(key, mapping=_segment_hash(r, now_s))
        write.expire(key, ttl)
        write.zadd(SEGMENT_INDEX_KEY, {r["segment_id"]: now_s})
        written += 1
    # Drop index members whose hash has expired, then keep the index itself alive.
    write.zremrangebyscore(SEGMENT_INDEX_KEY, "-inf", now_s - ttl)
    write.expire(SEGMENT_INDEX_KEY, ttl)
    write.execute()
    return written


def get_segment(client, segment_id: str) -> dict:
    return client.hgetall(SEGMENT_KEY_PREFIX + segment_id)


def recent_segments(client, limit: int = 20):
    """[(segment_id, updated_at_epoch_s), ...] newest first."""
    return client.zrevrange(SEGMENT_INDEX_KEY, 0, limit - 1, withscores=True)


# --------------------------------------------------------------------------
# Congestion events (feeds the frontend incident list)
# --------------------------------------------------------------------------

def severity_for(speed_kmh: float) -> str:
    return "high" if speed_kmh < HEAVY_BELOW_KMH else "medium"


def to_incident(e: dict) -> dict:
    speed = float(e["speed_kmh"])
    return {
        "event_id": e["event_id"],
        "segment_id": e["segment_id"],
        "road_name": e.get("road_name") or "Unknown road",
        "event_type": "congestion",
        "severity": severity_for(speed),
        "occurred_at": _iso(int(e["timestamp"])),
        "latitude": e.get("latitude"),
        "longitude": e.get("longitude"),
        "speed_kmh": speed,
        "description": f"Traffic moving at {speed:g} km/h",
    }


def push_events(client, events, ttl=None) -> int:
    """Push congestion events (speed < 35 km/h) onto traffic:events:recent, newest first."""
    ttl = events_ttl() if ttl is None else ttl
    unique = {}
    for e in events:
        if float(e["speed_kmh"]) < CONGESTION_BELOW_KMH:
            unique[e["event_id"]] = e
    if not unique:
        return 0
    p = client.pipeline()
    for e in sorted(unique.values(), key=lambda x: int(x["timestamp"])):
        p.lpush(EVENTS_KEY, json.dumps(to_incident(e)))
    p.ltrim(EVENTS_KEY, 0, MAX_RECENT_EVENTS - 1)
    p.expire(EVENTS_KEY, ttl)
    p.execute()
    return len(unique)
