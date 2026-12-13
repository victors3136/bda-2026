#!/usr/bin/env python3
"""Download the Cluj-Napoca road network from Hugging Face into producer/roads.json."""

import io
import json
import math
from pathlib import Path
from urllib.request import urlopen

import pyarrow.parquet as pq

URL = ("https://huggingface.co/datasets/victors3136/cluj-napoca-road-network/resolve/"
       "272dc59e380d38e0b59116221d68f67e206495d7/data/train-00000-of-00001.parquet")
OUTPUT = Path(__file__).resolve().parent / "producer" / "roads.json"


def number(value):
    return value if isinstance(value, (int, float)) and math.isfinite(value) else 0


with urlopen(URL, timeout=120) as response:
    rows = pq.read_table(io.BytesIO(response.read())).to_pylist()

roads = [{
    "edge_id": r["edge_id"],
    "u": r["u"],
    "v": r["v"],
    "name": r["name"] if isinstance(r["name"], str) else "",
    "highway": r["highway"] if isinstance(r["highway"], str) else "",
    "lat": r["centroid_lat"],
    "lon": r["centroid_lon"],
    "length": number(r["length"]),
    "free_flow_kmh": number(r["baseline_free_flow_kmh"]),
    "maxspeed_kmh": number(r["maxspeed_kmh"]),
    "current_kmh": number(r["tt_current_speed"]) if r["has_tomtom_match"] else 0,
    "closed": bool(r["tt_road_closure"]),
} for r in rows if number(r["baseline_free_flow_kmh"]) > 0]

OUTPUT.write_text(json.dumps(roads, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
print(f"Wrote {len(roads)} roads to {OUTPUT}")
