from typing import Optional
import uvicorn
from deltalake import DeltaTable
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="Cluj Traffic Serving API (Delta Lake -> Streamlit)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

GOLD_PATH = "./delta_data/hourly_road_averages"


@app.get("/api/traffic/aggregates")
def get_aggregates(
    hour: Optional[int] = Query(None, ge=0, le=23, description="Filtreaza dupa ora (0-23)"),
    road_name: Optional[str] = Query(None, description="Filtreaza dupa numele strazii"),
):
    try:
        df = DeltaTable(GOLD_PATH).to_pandas()
    except Exception as e:
        raise HTTPException(
            status_code=503,
            detail=f"Datele agregate nu sunt înca disponibile: {str(e)}",
        )

    if hour is not None and "hour" in df.columns:
        df = df[df["hour"] == hour]
    if road_name is not None and "road_name" in df.columns:
        df = df[df["road_name"].str.contains(road_name, case=False, na=False)]

    records = df.where(df.notnull(), None).to_dict(orient="records")
    return {"data": records}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)