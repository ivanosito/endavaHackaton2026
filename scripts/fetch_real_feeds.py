"""Fetch real NYC data into the feeds/ directory.

This is OPTIONAL — the synthetic feeds from generate_example_feeds.py work
out of the box. Use this to pull a window of real data for richer demos.

Examples:
    python scripts/fetch_real_feeds.py --start 2024-11-01 --end 2024-11-14
    python scripts/fetch_real_feeds.py --start 2024-11-01 --end 2024-11-14 --only 311 weather

Requires internet. Each fetcher writes feeds/<name>/data.jsonl + manifest.yaml.
"""
import argparse
import json
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

FEEDS = Path(__file__).resolve().parents[1] / "feeds"


def write_manifest_file(path, manifest):
    lines = []
    for key, value in manifest.items():
        if isinstance(value, dict):
            lines.append(f"{key}:")
            for nested_key, nested_value in value.items():
                lines.append(f"  {nested_key}: {nested_value}")
        else:
            lines.append(f"{key}: {value}")
    path.write_text("\n".join(lines) + "\n")


def write_feed(name, rows, ts_field, *, description="", location=None, tz="America/New_York"):
    d = FEEDS / name
    d.mkdir(parents=True, exist_ok=True)
    with open(d / "data.jsonl", "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    manifest = {
        "name": name,
        "timestamp_field": ts_field,
        "timestamp_format": "iso8601",
        "timezone": tz,
        "description": description,
    }
    if location:
        manifest["location"] = location
    write_manifest_file(d / "manifest.yaml", manifest)
    print(f"  wrote {name}: {len(rows)} events")


def fetch_311(start: str, end: str):
    """NYC 311 via Socrata. No key required up to ~1000/h."""
    params = {
        "$where": f"created_date between '{start}T00:00:00' and '{end}T23:59:59'",
        "$select": "created_date,complaint_type,descriptor,incident_zip,latitude,longitude,borough",
        "$limit": "50000",
    }
    url = (
        "https://data.cityofnewyork.us/resource/erm2-nwe9.json?"
        + urllib.parse.urlencode(params)
    )
    print(f"Fetching 311…")
    with urllib.request.urlopen(url) as r:
        rows = json.load(r)
    # Drop rows without coords
    rows = [r for r in rows if r.get("latitude") and r.get("longitude")]
    write_feed(
        "nyc_311", rows, "created_date",
        description=f"NYC 311 complaints {start} → {end}",
        location={"lat_field": "latitude", "lon_field": "longitude"},
    )


def fetch_weather(start: str, end: str):
    """Open-Meteo historical archive. No key required."""
    params = {
        "latitude": "40.7128",
        "longitude": "-74.0060",
        "start_date": start,
        "end_date": end,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,weather_code",
        "timezone": "UTC",
    }
    url = (
        "https://archive-api.open-meteo.com/v1/archive?"
        + urllib.parse.urlencode(params)
    )
    print(f"Fetching weather…")
    with urllib.request.urlopen(url) as r:
        data = json.load(r)
    h = data["hourly"]
    rows = []
    for i, t in enumerate(h["time"]):
        rows.append({
            "observed_at": t + "Z",
            "temp_c": h["temperature_2m"][i],
            "precipitation_mm": h["precipitation"][i],
            "wind_mps": h["wind_speed_10m"][i],
            "weather_code": h["weather_code"][i],
        })
    write_feed(
        "weather", rows, "observed_at",
        description=f"NYC hourly weather {start} → {end} (Open-Meteo archive)",
        tz="UTC",
    )


def fetch_collisions(start: str, end: str):
    """NYC Motor Vehicle Collisions via Socrata."""
    params = {
        "$where": f"crash_date between '{start}T00:00:00' and '{end}T23:59:59'",
        "$limit": "50000",
    }
    url = (
        "https://data.cityofnewyork.us/resource/h9gi-nx95.json?"
        + urllib.parse.urlencode(params)
    )
    print(f"Fetching collisions…")
    with urllib.request.urlopen(url) as r:
        rows = json.load(r)
    rows = [r for r in rows if r.get("latitude") and r.get("longitude")]
    # Combine crash_date and crash_time into one ISO timestamp
    for r in rows:
        d = r.get("crash_date", "")[:10]
        t = r.get("crash_time", "00:00")
        if len(t) == 4: t = "0" + t
        r["crash_ts"] = f"{d}T{t}:00"
    write_feed(
        "collisions", rows, "crash_ts",
        description=f"NYC motor vehicle collisions {start} → {end}",
        location={"lat_field": "latitude", "lon_field": "longitude"},
    )


FETCHERS = {
    "311": fetch_311,
    "weather": fetch_weather,
    "collisions": fetch_collisions,
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True, help="YYYY-MM-DD")
    p.add_argument("--end", required=True, help="YYYY-MM-DD")
    p.add_argument("--only", nargs="+", choices=list(FETCHERS.keys()),
                   help="Only run these fetchers")
    args = p.parse_args()

    names = args.only or list(FETCHERS.keys())
    for n in names:
        try:
            FETCHERS[n](args.start, args.end)
        except Exception as e:
            print(f"  FAILED {n}: {e}")


if __name__ == "__main__":
    main()
