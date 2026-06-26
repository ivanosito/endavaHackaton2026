# NYC Pulse

A hackathon about reading a city's rhythm in real time.

Cities have a heartbeat, and New York's is written in its data. When a concert lets out, a subway line goes down, a storm rolls in, or a protest forms, the signals show up almost instantly in taxi pickups, 311 calls, and transit feeds. The challenge is reading those signals as they happen — and figuring out what they actually mean.

This repo ships you a **replay service** that streams historical NYC data as if it were live. Your job is to build a system that watches the stream, detects when something unusual is happening, and explains why.

---

## The Challenge

Build an anomaly detection and explanation system around the NYC Pulse feed. There are three rough tiers. How far you push past the MVP is up to you.

### Tier 1 — MVP (the floor)

A working dashboard, no agents required. Prove you can handle the data.

- Connect to the taxi feed
- Compute zone-level pickup/dropoff rates in rolling windows
- Detect statistical anomalies (e.g. z-score vs day-of-week / hour-of-day baseline)
- Render a live map of NYC with zones colored by deviation from normal
- Show a feed of detected anomalies with timestamp, zone, and magnitude

If this works end-to-end and looks good, you're in good shape.

### Tier 2 — Multi-Agent (the target)

Make the system *reason* about what it sees. An anomaly without explanation is just a number — agents turn it into a story.

- At least 3 specialized agents with distinct roles (e.g. anomaly detector, transit correlator, news/event correlator, synthesizer)
- Integrate at least 2 feeds beyond taxi data (MTA, weather, 311, events, news, anything you find)
- Produce a human-readable "incident card" per anomaly: *what happened, where, when, likely cause, confidence*
- Surface the agent reasoning on the dashboard — let viewers see *how* the system reached its conclusion
- Handle disagreement: what happens when the weather agent says "rainstorm" and the events agent says "Knicks game ended"? Both can be true. Design for it.

### Tier 3 — Creativity Bonus (the ceiling)

This is where teams separate themselves. Pick one or invent your own:

- **Predictive mode** — forecast anomalies 30–60 minutes out, not just detect them
- **Counterfactual reasoning** — *"if the L train hadn't gone down, this surge wouldn't have happened"*
- **Memory & learning** — recognize recurring patterns (every Knicks home game has this signature) and improve over time
- **Natural language interface** — *"show me anomalies caused by weather last week"*
- **Cross-modal evidence** — pull a relevant photo, tweet, or article to corroborate the explanation
- **Economic impact estimation** — translate disruptions into rider/driver dollar impact
- **Voice briefing** — a 30-second spoken city update generated from the day's incidents
- **Bring your own data** — add a feed nobody else is using and make it pay off

---

## Quick Start

### 1. Run the replay service

The service ships in Docker. It loads the included historical data and streams it over WebSockets.

```bash
docker compose up --build
```

The service is live at `http://localhost:8000`. Leave this terminal running.

Verify it's working:

```bash
curl http://localhost:8000/feeds | jq
```

You should see four feeds loaded: `taxi_trips`, `mta_alerts`, `weather`, `events`.

### 2. Set up your dev environment

We use [uv](https://docs.astral.sh/uv/) for Python package management — fast, reproducible, keeps your system Python clean. Install it once:

```bash
# macOS / Linux
curl -LsSf https://astral.sh/uv/install.sh | sh

# Windows (PowerShell)
powershell -c "irm https://astral.sh/uv/install.ps1 | iex"
```

From the repo root, in a new terminal:

```bash
# Create an isolated venv in .venv/
uv venv

# Activate it
source .venv/bin/activate          # macOS / Linux
# .venv\Scripts\activate           # Windows

# Install the example client deps
uv pip install websockets
```

Everything lives in `.venv/`. Your system Python is untouched.

### 3. Connect to the feed

```bash
# Stream all events
python examples/client_python.py

# Or one feed
python examples/client_python.py taxi_trips
```

Or open `examples/client_browser.html` in a browser for a visual feed with pause/resume controls.

You should see events streaming in timestamp order, with a taxi surge kicking in around Madison Square Garden roughly 2 minutes after startup (at the default 60x speed — that's a Knicks game in the synthetic data).

### 4. Start building

When you start writing your agents, just add libraries to the same venv:

```bash
uv pip install langgraph openai anthropic fastapi  # or whatever your stack needs
```

---

## The Data

Four feeds are loaded by default. They're synthetic for the starter kit so you can run end-to-end immediately, but the same loader works with real data — see "Adding your own feeds" below.

| Feed          | Description                                |
| ------------- | ------------------------------------------ |
| `taxi_trips`  | Yellow/green/HVFHV pickup events           |
| `mta_alerts`  | Subway service alerts                      |
| `weather`     | Hourly observations from LaGuardia         |
| `events`      | Scheduled concerts, games, etc.            |

### Suggested real data sources (free, programmatically accessible)

Optional but encouraged. `scripts/fetch_real_feeds.py` already pulls 311, weather, and collisions — extend it for anything else.

- **NYC TLC Trip Records** — taxi and rideshare trips, monthly Parquet files. `https://d37ci6vzurychx.cloudfront.net/trip-data/`
- **NYC 311** — non-emergency complaints, via the Socrata API
- **MTA GTFS-Realtime** — subway alerts (no API key needed)
- **NOAA / Open-Meteo** — historical hourly weather
- **NYC Open Data** — street closures, film permits, collisions, special events
- **GDELT 2.0** — global news mentions, queryable by date and geography
- **Reddit r/nyc, Gothamist RSS** — local sentiment and breaking news

You can also bring in feeds nobody asked for — FDNY dispatches, Citi Bike trips, flight arrivals at LaGuardia, protest permits, anything with a timestamp. Creative integrations score points.

---

## Adding Your Own Feeds

Drop a directory into `feeds/` with a `manifest.yaml` and a data file. The service picks it up automatically. Restart the container, or `POST /feeds/reload`.

```
feeds/
└── my_feed/
    ├── manifest.yaml
    └── data.jsonl       # or *.csv, or *.parquet
```

### Manifest spec

```yaml
name: my_feed                    # unique name, becomes the WS topic
timestamp_field: incident_time   # name of the timestamp column
timestamp_format: iso8601        # iso8601 | epoch_seconds | epoch_millis | strptime pattern
timezone: America/New_York       # only used if timestamps are naive
description: "FDNY dispatches"
file: data.jsonl                 # glob pattern, relative to this dir
location:                        # optional
  lat_field: latitude
  lon_field: longitude
streaming: false                 # see "Streaming mode" below
streaming_batch_size: 10000      # rows per chunk when streaming
```

### Supported data formats

- **JSONL** — one JSON object per line (recommended)
- **CSV** — first row must be a header
- **Parquet** — any schema

### Multiple files per feed

The `file` field is a glob, so a feed can span many files. Useful when you have monthly Parquet files or daily JSONL dumps:

```yaml
file: "yellow_tripdata_2024-*.parquet"
```

All matched files are loaded and sorted by timestamp together.

### Streaming mode (large Parquet feeds)

For feeds too large to fit in memory — say, a year of TLC taxi data — set `streaming: true`. The loader iterates row groups on demand via `pyarrow.dataset`, keeping memory roughly constant regardless of size.

```yaml
name: taxi_yellow_2024
timestamp_field: tpep_pickup_datetime
file: "yellow_tripdata_2024-*.parquet"
streaming: true
```

Constraints:
- Only `.parquet` files are supported in streaming mode
- Each file must already be sorted by the timestamp column (TLC's files generally are)
- `time_range` is not eagerly computed and shows as `null` in `GET /feeds`

Use materialized mode for small/medium feeds. Switch to streaming for anything over a few GB.

---

## Service Reference

### REST endpoints

| Method | Path                | Description                                       |
| ------ | ------------------- | ------------------------------------------------- |
| GET    | `/`                 | Service info + current status                     |
| GET    | `/status`           | Engine state (speed, paused, current event time)  |
| GET    | `/feeds`            | List of loaded feeds with metadata                |
| POST   | `/control/speed`    | Body: `{"speed": 600}`                            |
| POST   | `/control/pause`    | Pause replay                                      |
| POST   | `/control/resume`   | Resume replay                                     |
| POST   | `/control/restart`  | Body: `{"start_time": "2024-11-12T18:00"}`        |
| POST   | `/feeds/reload`     | Re-scan `feeds/` directory                        |

### WebSocket endpoints

| Path               | Description                              |
| ------------------ | ---------------------------------------- |
| `/feed/{name}`     | Events from a single feed                |
| `/feed/all`        | All feeds, multiplexed in time order     |

Every event includes two injected fields: `_feed` (the feed name) and `_ts` (UTC ISO 8601 timestamp). Everything else passes through from the source.

### Configuration

Set via env vars (in `docker-compose.yml` or `docker run -e`):

| Variable      | Default      | Description                                       |
| ------------- | ------------ | ------------------------------------------------- |
| `SPEED`       | `60`         | Replay multiplier. 60 = 1 minute of NYC per second |
| `START_TIME`  | earliest     | ISO 8601 timestamp to start from                  |
| `AUTOSTART`   | `true`       | Start replay automatically on boot                |
| `CONTROL_API` | `enabled`    | Set to `disabled` to lock controls                |
| `FEEDS_DIR`   | `/app/feeds` | Where to look for feed directories                |

### Suggested speeds

| Use case            | Speed   |
| ------------------- | ------- |
| Step-through debug  | 1x      |
| Active development  | 60x     |
| Integration tests   | 600x    |
| Final demo          | 60–300x |

Switch live with `POST /control/speed`. Takes effect within ~50ms.

---

## Suggested Architecture

You can structure this however you want, but here's a pattern that works well:

```
    NYC Pulse replay service  (Docker)
              │
              │  WebSocket  ws://localhost:8000/feed/all
              ▼
       ┌──────────────┐
       │  Ingest      │  parses events, writes to in-memory state or DB
       └──────┬───────┘
              │
              ▼
       ┌──────────────────────────────────────┐
       │  Agent orchestration                  │
       │                                       │
       │  ┌──────────┐  ┌──────────┐  ┌─────┐ │
       │  │ Anomaly  │  │ Context  │  │ ... │ │
       │  │ detector │  │ enricher │  │     │ │
       │  └────┬─────┘  └────┬─────┘  └──┬──┘ │
       │       └─────┬───────┴───────────┘    │
       │             ▼                         │
       │       ┌──────────────┐                │
       │       │ Synthesizer  │  produces      │
       │       │              │  incident card │
       │       └──────────────┘                │
       └──────────────┬───────────────────────┘
                      │
                      ▼
              ┌──────────────┐
              │  Dashboard   │  map + incident feed + agent trace
              └──────────────┘
```

Things worth thinking about up front:
- **Subscribe to `/feed/all`** if your agents need cross-feed correlation. One socket, events in strict timestamp order, much simpler than juggling four.
- **Reason in event-time, not wall-clock time.** Use the `_ts` field as the source of truth — your agents should not care that the service is running at 60x.
- **Log every agent decision** with the event-time it happened and the inputs it saw. Your dashboard's "agent trace" view is usually the most impressive demo element.
- **Buffer windowed computations.** Anomaly detection over a rolling 15-min window is just a deque keyed by `_ts`.

---

## Judging

Suggested weights — organizers will confirm the final rubric.

- **Works end-to-end** (25%) — does it actually run on the data?
- **Multi-agent design quality** (25%) — are agents genuinely specialized and collaborating, or is it a pipeline in a costume?
- **Insight quality** (20%) — does the system find non-obvious things and explain them well?
- **Dashboard & UX** (15%) — can a non-technical person understand what's happening?
- **Creativity / extra mile** (15%) — the wow factor

---

## Deliverables

- Working code in a repo (yours, not this one)
- A 5-minute live demo with at least one anomaly walked through end-to-end
- A one-page architecture diagram showing your agents and data flows
- A short writeup of the *most interesting* anomaly your system detected and how it figured it out

---

## Tips

- **The first hour is for plumbing, not agents.** Get the WebSocket connected, get one chart rendering, get one anomaly fired into the UI. Then build the agents on top.
- **Pause during your demo.** Setting up a 30-second scripted walkthrough of one anomaly is way more compelling than letting events fly past. The browser client has pause buttons built in.
- **Pick your demo window deliberately.** A good demo is usually 90 seconds at high speed building up to an anomaly, then slowing down (or pausing) when your agents catch it. `POST /control/speed` lets you do that live.
- **Add a custom feed early.** Teams that find and integrate a clever extra data source consistently stand out.
- **Keep your dashboard honest.** Don't fake the agent reasoning. Showing real (and occasionally wrong) agent output is more compelling than a perfect script.

---

## Repo Layout

```
nyc-pulse-replay/
├── src/
│   ├── main.py          # FastAPI app, REST + WebSocket
│   ├── replay.py        # core engine: clock, merge, broadcast
│   ├── loader.py        # JSONL/CSV/Parquet loader + Feed abstraction
│   └── manifest.py      # manifest schema
├── feeds/               # mounted volume — drop new feeds here
│   ├── taxi_trips/
│   ├── mta_alerts/
│   ├── weather/
│   └── events/
├── examples/
│   ├── client_python.py
│   └── client_browser.html
├── scripts/
│   ├── generate_example_feeds.py
│   ├── fetch_real_feeds.py
│   └── test_offline.py
├── pyproject.toml
├── Dockerfile
└── docker-compose.yml
```

---

## How the Service Works (briefly)

On startup, the service scans `feeds/` for subdirectories with a `manifest.yaml`. Each becomes a `Feed` object — either materialized (loaded into memory and sorted) or streaming (lazy Parquet iteration).

The replay loop uses `heapq.merge` over each feed's event iterator to produce a single globally sorted stream. Between two consecutive events with timestamps `t1` and `t2`, it sleeps `(t2 - t1) / speed` seconds, then broadcasts the next event to all subscribers of that feed's topic — plus subscribers of `/feed/all`.

Pause, resume, and speed changes take effect within ~50ms.

That's the whole thing. ~300 lines of Python.

---

Have fun. Build something interesting.
