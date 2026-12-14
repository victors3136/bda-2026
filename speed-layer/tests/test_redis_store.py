"""Run from speed-layer/:  pip install pytest fakeredis redis  &&  python -m pytest tests"""
import json
import os
import sys

import fakeredis
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import redis_store as store  # noqa: E402

MIN = 60_000
T0 = 1_767_073_800_000  # a minute boundary


def row(seg, end_min, speed=30.0, count=1, **extra):
    end = T0 + end_min * MIN
    return {"segment_id": seg, "window_start_ms": end - 5 * MIN, "window_end_ms": end,
            "average_speed_kmh": speed, "vehicle_count": count, **extra}


@pytest.fixture
def r():
    return fakeredis.FakeRedis(decode_responses=True)


def test_sliding_windows_pick_trailing_full_window_not_newest(r):
    # One new event at minute 0 touches windows ending at +1..+5.
    rows = [row("s1", m, speed=10.0 * m) for m in range(1, 6)]
    chosen = store.select_current_windows(rows)
    assert len(chosen) == 1
    assert chosen[0]["window_end_ms"] == T0 + 1 * MIN


def test_one_row_per_segment_regardless_of_row_order(r):
    rows = [row("a", m, speed=m) for m in (5, 1, 3, 2, 4)] + [row("b", m, speed=m) for m in (2, 1)]
    for shuffled in (rows, list(reversed(rows))):
        chosen = {c["segment_id"]: c for c in store.select_current_windows(shuffled)}
        assert chosen["a"]["window_end_ms"] == T0 + 1 * MIN
        assert chosen["b"]["window_end_ms"] == T0 + 1 * MIN


def test_write_sets_hash_ttl_index(r):
    n = store.write_segments(r, [row("s1", 1, speed=22.5, count=3, latitude=46.7, longitude=23.6,
                                     road_name="Strada X", free_flow_kmh=45.0)], ttl=1800, now_s=1000)
    assert n == 1
    h = r.hgetall("traffic:segment:s1")
    assert h["average_speed_kmh"] == "22.5" and h["vehicle_count"] == "3"
    assert h["latitude"] == "46.7" and h["road_name"] == "Strada X"
    assert h["congestion_ratio"] == "0.5"
    assert h["updated_at"] == "1000"
    assert 0 < r.ttl("traffic:segment:s1") <= 1800
    assert r.zscore("traffic:segments:updated", "s1") == 1000


def test_optional_fields_omitted_when_missing(r):
    store.write_segments(r, [row("s1", 1)], now_s=1000)
    h = r.hgetall("traffic:segment:s1")
    assert "latitude" not in h and "congestion_ratio" not in h


def test_older_window_never_overwrites_newer(r):
    store.write_segments(r, [row("s1", 10, speed=50.0)], now_s=1000)
    n = store.write_segments(r, [row("s1", 3, speed=5.0)], now_s=1001)
    assert n == 0
    assert r.hget("traffic:segment:s1", "average_speed_kmh") == "50.0"


def test_same_window_updates_in_place(r):
    store.write_segments(r, [row("s1", 1, speed=20.0, count=1)], now_s=1000)
    store.write_segments(r, [row("s1", 1, speed=30.0, count=2)], now_s=1001)
    h = r.hgetall("traffic:segment:s1")
    assert h["vehicle_count"] == "2" and h["average_speed_kmh"] == "30.0"


def test_stale_index_members_pruned(r):
    store.write_segments(r, [row("old", 1)], ttl=100, now_s=1000)
    store.write_segments(r, [row("new", 1)], ttl=100, now_s=2000)
    assert r.zrange("traffic:segments:updated", 0, -1) == ["new"]


def test_empty_batch_is_noop(r):
    assert store.write_segments(r, []) == 0
    assert r.keys("*") == []


def ev(i, speed, ts=T0):
    return {"event_id": f"e{i}", "segment_id": "s1", "timestamp": ts + i, "latitude": 46.7,
            "longitude": 23.6, "speed_kmh": speed, "road_name": ""}


def test_only_congestion_events_pushed_newest_first_and_deduped(r):
    n = store.push_events(r, [ev(1, 50), ev(2, 15), ev(3, 30), ev(3, 30), ev(4, 40)])
    assert n == 2
    items = [json.loads(x) for x in r.lrange("traffic:events:recent", 0, -1)]
    assert [i["event_id"] for i in items] == ["e3", "e2"]      # newest at head
    assert items[1]["severity"] == "high" and items[0]["severity"] == "medium"
    assert items[0]["road_name"] == "Unknown road"
    assert items[0]["occurred_at"].startswith("2025-12-30")
    assert r.ttl("traffic:events:recent") > 0


def test_events_list_is_capped(r):
    store.push_events(r, [ev(i, 10) for i in range(store.MAX_RECENT_EVENTS + 50)])
    assert r.llen("traffic:events:recent") == store.MAX_RECENT_EVENTS
