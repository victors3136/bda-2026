from dataclasses import dataclass
from typing import Optional

@dataclass
class TrafficEvent:
    event_id: str
    stream_id: str      # car id, stable across events (car_0 .. car_199)
    segment_id: str     # road-network edge id (edge_id in the road dataset)
    timestamp: int      # epoch ms
    latitude: float
    longitude: float
    speed_kmh: float
    road_name: Optional[str] = None
    highway: Optional[str] = None
    length_m: Optional[float] = None
    free_flow_kmh: Optional[float] = None
    congestion_ratio: Optional[float] = None

REQUIRED_FIELDS = ("stream_id", "segment_id", "timestamp", "latitude", "longitude", "speed_kmh")

def is_valid_event(e: dict) -> bool:
    """Same rule the Spark job applies: required fields present, non-empty segment_id."""
    if any(e.get(f) is None for f in REQUIRED_FIELDS):
        return False
    return bool(str(e["segment_id"]).strip()) and bool(str(e["stream_id"]).strip())

def area_id(e: dict) -> str:
    """Road segment id. Events without one are rejected by the Spark job (no cell fallback)."""
    return e["segment_id"]
