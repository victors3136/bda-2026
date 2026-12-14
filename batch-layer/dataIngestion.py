from typing import List, Union
import pandas as pd
import uvicorn
from deltalake import write_deltalake
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Cluj Traffic Ingestion API (Victor -> Delta Lake)")

DELTA_RAW_PATH = "./delta_data/raw_traffic_events"


class TrafficEvent(BaseModel):
    event_id: str
    stream_id: str
    segment_id: str
    timestamp: int  # UTC epoch milliseconds
    latitude: float
    longitude: float
    speed_kmh: int  # 0 on closed roads
    road_name: str = Field(default="")
    highway: str
    length_m: float
    free_flow_kmh: int
    congestion_ratio: float


def _save_to_delta(payload: Union[TrafficEvent, List[TrafficEvent]]) -> int:
    events = payload if isinstance(payload, list) else [payload]
    if not events:
        return 0

    rows = [e.model_dump() for e in events]
    df = pd.DataFrame(rows)

    # inlocuim numele de strada goale cu "Unknown Road"
    df["road_name"] = (
        df["road_name"].fillna("").str.strip().replace("", "Unknown Road")
    )

    # Convertim UTC epoch milliseconds in datetime și extragem data pentru partiționare
    df["event_timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
    df["event_date"] = df["event_timestamp"].dt.strftime("%Y-%m-%d")

    write_deltalake(
        DELTA_RAW_PATH,
        df,
        mode="append",
        partition_by=["event_date"],
    )
    return len(rows)


# Accepta apeluri POST atât pe /api/traffic/ingest, cât și pe /write
@app.post("/api/traffic/ingest")
@app.post("/write")
def ingest_events(payload: Union[TrafficEvent, List[TrafficEvent]]):
    try:
        count = _save_to_delta(payload)
        return {"status": "ok", "records_written": count}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Delta Lake write error: {str(e)}")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
