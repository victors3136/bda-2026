import random
import time
from datetime import datetime, timezone
import requests

INGEST_URL = "http://localhost:8001/api/traffic/ingest"

# Segmente reale de drum din Cluj-Napoca
CLUJ_SEGMENTS = [
    {
        "segment_id": "5040332043_3281734363_0",
        "road_name": "Strada Izlazului",
        "highway": "secondary",
        "latitude": 46.7554476,
        "longitude": 23.5604593,
        "length_m": 210.0,
        "free_flow_kmh": 38,
    },
    {
        "segment_id": "1029384756_9988776655_0",
        "road_name": "Bulevardul 21 Decembrie 1989",
        "highway": "primary",
        "latitude": 46.7745120,
        "longitude": 23.5982340,
        "length_m": 650.0,
        "free_flow_kmh": 50,
    },
    {
        "segment_id": "2233445566_7788990011_0",
        "road_name": "Calea Turzii",
        "highway": "primary",
        "latitude": 46.7589100,
        "longitude": 23.5941200,
        "length_m": 820.0,
        "free_flow_kmh": 50,
    },
    {
        "segment_id": "3344556677_1122334455_0",
        "road_name": "Strada Memorandumului",
        "highway": "primary",
        "latitude": 46.7694500,
        "longitude": 23.5855100,
        "length_m": 410.0,
        "free_flow_kmh": 40,
    },
    {
        "segment_id": "4455667788_6677889900_0",
        "road_name": "Calea Mănăștur",
        "highway": "primary",
        "latitude": 46.7618200,
        "longitude": 23.5684300,
        "length_m": 540.0,
        "free_flow_kmh": 45,
    },
]

# Scenarii ciclice care modifica vizibil mediile la fiecare cateva runde
SCENARIOS = [
    {"name": "ORA DE VARF DIMINEAȚA (Aglomerat)", "hour": 8, "speed_factor": (0.20, 0.45), "closure_chance": 0.10},
    {"name": "PRANZ (Trafic fluid)", "hour": 13, "speed_factor": (0.75, 1.00), "closure_chance": 0.00},
    {"name": "ORA DE VARF SEARA (Blocaje)", "hour": 17, "speed_factor": (0.15, 0.40), "closure_chance": 0.15},
    {"name": "NOAPTE (Drumuri libere)", "hour": 23, "speed_factor": (0.90, 1.00), "closure_chance": 0.00},
]


def build_timestamp_for_hour(target_hour: int) -> int:
    """Creeaza un timestamp UTC în milisecunde pentru ziua curenta, dar la ora simulata."""
    now = datetime.now(timezone.utc)
    simulated_dt = now.replace(hour=target_hour, minute=random.randint(0, 59), second=random.randint(0, 59), microsecond=0)
    return int(simulated_dt.timestamp() * 1000)


def generate_dynamic_batch(round_idx: int, num_events: int = 12) -> tuple[list[dict], str, int]:
    # Schimba scenariul la fiecare 3 runde ca sa vezi clar cum se modifica mediile
    scenario = SCENARIOS[(round_idx // 3) % len(SCENARIOS)]
    target_hour = scenario["hour"]
    min_f, max_f = scenario["speed_factor"]

    events = []
    for _ in range(num_events):
        car_id = f"car_{random.randint(0, 199)}"
        seg = random.choice(CLUJ_SEGMENTS)
        ts_ms = build_timestamp_for_hour(target_hour)
        minute_bucket = ts_ms // 60000

        if random.random() < scenario["closure_chance"]:
            speed = 0  # Drum blocat / închis
        else:
            factor = random.uniform(min_f, max_f)
            speed = max(5, int(round(seg["free_flow_kmh"] * factor)))

        congestion_ratio = round(speed / seg["free_flow_kmh"], 3)

        events.append({
            "event_id": f"{car_id}-{minute_bucket}-{random.randint(1000, 9999)}",
            "stream_id": car_id,
            "segment_id": seg["segment_id"],
            "timestamp": ts_ms,
            "latitude": seg["latitude"],
            "longitude": seg["longitude"],
            "speed_kmh": speed,
            "road_name": seg["road_name"],
            "highway": seg["highway"],
            "length_m": seg["length_m"],
            "free_flow_kmh": seg["free_flow_kmh"],
            "congestion_ratio": congestion_ratio,
        })

    # Adaugam 1 duplicat intenaionat ca sa verificam ca Spark nu îl numara de 2 ori
    events.append(events[0].copy())
    return events, scenario["name"], target_hour


if __name__ == "__main__":
    print(f"Pornire simulator dinamic -> {INGEST_URL} (Ctrl+C pentru oprire)\n")
    round_num = 0
    while True:
        batch, scenario_name, sim_hour = generate_dynamic_batch(round_num, num_events=12)
        try:
            resp = requests.post(INGEST_URL, json=batch, timeout=5)
            print(
                f"[Runda #{round_num + 1}] Scenariu: {scenario_name} (hour={sim_hour}) | "
                f"Trimise: {len(batch)} (1 duplicat) -> HTTP {resp.status_code}"
            )
        except Exception as e:
            print(f"[Runda #{round_num + 1}] Eroare conexiune: {e}")

        round_num += 1
        time.sleep(5)