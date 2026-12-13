#!/usr/bin/env python3
"""Materialize the public Hugging Face train split as a versioned Lambda index."""

import argparse
import io
import json
import math
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

import pyarrow.parquet as pq

DATASET = "victors3136/cluj-napoca-road-network"
DEFAULT_REVISION = "272dc59e380d38e0b59116221d68f67e206495d7"


def download(url):
    request = Request(url, headers={"User-Agent": "cluj-traffic-dataset/1.0"})
    with urlopen(request, timeout=120) as response:
        return response.read()


def prepare(revision, output):
    info = json.loads(download(
        f"https://huggingface.co/api/datasets/{DATASET}/revision/{quote(revision, safe='')}"
    ))
    commit = info["sha"]
    table = pq.read_table(io.BytesIO(download(
        f"https://huggingface.co/datasets/{DATASET}/resolve/{commit}/data/train-00000-of-00001.parquet"
    )))
    roads = table.to_pylist()
    if not roads:
        raise ValueError("Dataset is empty")
    seen = set()
    for road in roads:
        for key, value in road.items():
            if isinstance(value, float) and not math.isfinite(value):
                road[key] = None
        edge_id = road.get("edge_id")
        if not edge_id or edge_id in seen:
            raise ValueError(f"Missing or duplicate edge_id: {edge_id!r}")
        seen.add(edge_id)
        for key, low, high in (("centroid_lat", -90, 90), ("centroid_lon", -180, 180)):
            value = road.get(key)
            if value is None or not low <= value <= high:
                raise ValueError(f"Invalid {key} for {edge_id}")
        if not road.get("length") or road["length"] <= 0:
            raise ValueError(f"Invalid length for {edge_id}")
        if not road.get("baseline_free_flow_kmh") or road["baseline_free_flow_kmh"] <= 0:
            raise ValueError(f"Invalid baseline speed for {edge_id}")
    snapshot = {"dataset": DATASET, "revision": commit, "split": "train", "roads": roads}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(snapshot, ensure_ascii=False, allow_nan=False, separators=(",", ":")), encoding="utf-8")
    print(f"Prepared {len(roads)} roads at revision {commit}: {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", default=DEFAULT_REVISION)
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parents[1] / "data" / "roads.json")
    args = parser.parse_args()
    prepare(args.revision, args.output)