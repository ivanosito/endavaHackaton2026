"""Minimal Python WebSocket client. Run while the replay service is up:

    uv venv && source .venv/bin/activate
    uv pip install websockets
    python examples/client_python.py             # all feeds
    python examples/client_python.py taxi_trips  # one feed
"""
import asyncio
import json
import sys

import websockets

FEED = sys.argv[1] if len(sys.argv) > 1 else "all"
URL = f"ws://localhost:8000/feed/{FEED}"


def location_summary(event):
    lat = event.get("pickup_lat") or event.get("latitude") or event.get("lat")
    lon = event.get("pickup_lon") or event.get("longitude") or event.get("lon")
    if lat is None or lon is None:
        return ""
    return f" lat={lat} lon={lon}"


async def main():
    print(f"Connecting to {URL}")
    async with websockets.connect(URL) as ws:
        async for raw in ws:
            event = json.loads(raw)
            feed = event.get("_feed", "?")
            ts = event.get("_ts", "?")
            # Pretty-print a few salient fields per feed
            if feed == "taxi_trips":
                summary = (
                    f"zone={event.get('pickup_zone')} "
                    f"fare=${event.get('fare_amount')}"
                    f"{location_summary(event)}"
                )
            elif feed == "nyc_311":
                summary = (
                    f"{event.get('complaint_type')}: {event.get('descriptor')}"
                    f" borough={event.get('borough')}"
                    f"{location_summary(event)}"
                )
            elif feed == "collisions":
                summary = (
                    f"collision zip={event.get('zip_code') or event.get('incident_zip')}"
                    f"{location_summary(event)}"
                )
            elif feed == "mta_alerts":
                summary = f"{event.get('route')}: {event.get('headline')}"
            elif feed == "weather":
                summary = f"{event.get('temp_f')}°F {event.get('conditions')}"
            elif feed == "events":
                summary = f"{event.get('name')} @ {event.get('venue')}"
            else:
                summary = json.dumps({k: v for k, v in event.items() if not k.startswith("_")})[:80]
            print(f"[{ts}] {feed:14s} {summary}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
