"""Generate small synthetic feeds so the service has something to replay
out of the box. Run from the repo root:

    python scripts/generate_example_feeds.py

Real NYC data fetchers live in scripts/fetch_real_feeds.py (optional).
"""
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

random.seed(42)

ROOT = Path(__file__).resolve().parents[1]
FEEDS = ROOT / "feeds"

# Anchor everything around a fictional Tuesday evening
T0 = datetime(2024, 11, 12, 18, 0, 0, tzinfo=timezone.utc)

NYC_ZONES = [
    ("Midtown East",       40.7547, -73.9707),
    ("Times Square",       40.7580, -73.9855),
    ("Financial District", 40.7074, -74.0113),
    ("Williamsburg",       40.7081, -73.9571),
    ("Upper East Side",    40.7735, -73.9565),
    ("Madison Sq Garden",  40.7505, -73.9934),
]


def write_jsonl(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def write_manifest(feed_dir: Path, **manifest):
    feed_dir.mkdir(parents=True, exist_ok=True)
    import yaml
    with open(feed_dir / "manifest.yaml", "w") as f:
        yaml.safe_dump(manifest, f, sort_keys=False)


# --- taxi trips (baseline + an MSG surge after 20:00) ----------------------

trips = []
for i in range(600):
    minute = random.uniform(0, 120)
    ts = T0 + timedelta(minutes=minute)
    # Bias trips toward MSG after t+120min (the "anomaly")
    if minute > 120:
        zone = "Madison Sq Garden" if random.random() < 0.5 else random.choice([z[0] for z in NYC_ZONES])
    else:
        zone = random.choice([z[0] for z in NYC_ZONES])
    lat, lon = next(((la, lo) for n, la, lo in NYC_ZONES if n == zone))
    trips.append({
        "pickup_datetime": ts.isoformat(),
        "pickup_zone": zone,
        "pickup_lat": lat + random.uniform(-0.003, 0.003),
        "pickup_lon": lon + random.uniform(-0.003, 0.003),
        "fare_amount": round(random.uniform(7, 45), 2),
        "trip_distance": round(random.uniform(0.5, 8.0), 2),
    })

# Add the MSG surge: 80 trips in a 15-min window after t+120
for _ in range(80):
    ts = T0 + timedelta(minutes=120 + random.uniform(0, 15))
    trips.append({
        "pickup_datetime": ts.isoformat(),
        "pickup_zone": "Madison Sq Garden",
        "pickup_lat": 40.7505 + random.uniform(-0.002, 0.002),
        "pickup_lon": -73.9934 + random.uniform(-0.002, 0.002),
        "fare_amount": round(random.uniform(10, 60), 2),
        "trip_distance": round(random.uniform(0.5, 12.0), 2),
    })

trips.sort(key=lambda r: r["pickup_datetime"])
write_jsonl(FEEDS / "taxi_trips" / "data.jsonl", trips)
write_manifest(
    FEEDS / "taxi_trips",
    name="taxi_trips",
    timestamp_field="pickup_datetime",
    timestamp_format="iso8601",
    timezone="UTC",
    location={"lat_field": "pickup_lat", "lon_field": "pickup_lon"},
    description="Synthetic taxi pickups, with a Knicks-game surge at MSG ~20:00.",
)

# --- weather (hourly) ------------------------------------------------------

weather = []
for h in range(3):
    ts = T0 + timedelta(hours=h)
    weather.append({
        "observed_at": ts.isoformat(),
        "station": "KLGA",
        "temp_f": round(48 + random.uniform(-2, 2), 1),
        "wind_mph": round(random.uniform(4, 10), 1),
        "conditions": "Clear",
    })
write_jsonl(FEEDS / "weather" / "data.jsonl", weather)
write_manifest(
    FEEDS / "weather",
    name="weather",
    timestamp_field="observed_at",
    timestamp_format="iso8601",
    timezone="UTC",
    description="Hourly weather observations from LaGuardia.",
)

# --- MTA alerts ------------------------------------------------------------

alerts = [
    {
        "issued_at": (T0 + timedelta(minutes=45)).isoformat(),
        "route": "6",
        "headline": "Northbound 6 trains running with delays due to signal problems",
        "severity": "moderate",
    },
    {
        "issued_at": (T0 + timedelta(minutes=130)).isoformat(),
        "route": "1",
        "headline": "Service change: 1 train skipping 28 St due to crowding",
        "severity": "minor",
    },
]
write_jsonl(FEEDS / "mta_alerts" / "data.jsonl", alerts)
write_manifest(
    FEEDS / "mta_alerts",
    name="mta_alerts",
    timestamp_field="issued_at",
    timestamp_format="iso8601",
    timezone="UTC",
    description="MTA subway service alerts.",
)

# --- events ---------------------------------------------------------------

events_data = [
    {
        "starts_at": (T0 + timedelta(minutes=30)).isoformat(),
        "ends_at":   (T0 + timedelta(minutes=120)).isoformat(),
        "venue": "Madison Square Garden",
        "lat": 40.7505,
        "lon": -73.9934,
        "name": "Knicks vs. Celtics",
        "attendance_estimate": 19500,
    }
]
write_jsonl(FEEDS / "events" / "data.jsonl", events_data)
write_manifest(
    FEEDS / "events",
    name="events",
    timestamp_field="starts_at",
    timestamp_format="iso8601",
    timezone="UTC",
    location={"lat_field": "lat", "lon_field": "lon"},
    description="Scheduled NYC events (concerts, games, etc.).",
)

print("Generated example feeds under", FEEDS)
for d in sorted(FEEDS.iterdir()):
    if d.is_dir():
        n = sum(1 for _ in open(d / "data.jsonl"))
        print(f"  {d.name:20s} {n:6d} events")
