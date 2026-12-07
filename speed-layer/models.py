from dataclasses import dataclass

@dataclass
class TrafficEvent:
    stream_id: str
    timestamp: int      # epoch ms
    latitude: float
    longitude: float
    speed_kmh: int

def area_id(e: dict) -> str:
    """Road segment once enrichment adds one; else a ~100 m grid cell."""
    if e.get("segment_id"):
        return e["segment_id"]
    return f"cell_{round(e['latitude'], 3)}_{round(e['longitude'], 3)}"