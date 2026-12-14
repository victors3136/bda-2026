"""Inspect speed-layer data in Redis.

    python redis_query.py                 # 20 most recently updated segments
    python redis_query.py <segment_id>    # one segment's hash
    python redis_query.py --events [N]    # N newest congestion events (default 10)

Run on the host with REDIS_HOST=localhost (the default); inside Compose use `redis`.
"""
import json
import sys

import redis_store as store


def main(argv) -> int:
    client = store.get_client()
    if argv and argv[0] == "--events":
        n = int(argv[1]) if len(argv) > 1 else 10
        for raw in client.lrange(store.EVENTS_KEY, 0, n - 1):
            print(json.dumps(json.loads(raw), indent=2))
        return 0
    if argv:
        record = store.get_segment(client, argv[0])
        if not record:
            print(f"No data for segment {argv[0]} (never seen or expired).")
            return 1
        for k, v in record.items():
            print(f"{k}: {v}")
        return 0
    rows = store.recent_segments(client, 20)
    if not rows:
        print("No segments in Redis yet.")
        return 1
    for segment_id, updated_at in rows:
        print(f"{segment_id}\tupdated_at={int(updated_at)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
