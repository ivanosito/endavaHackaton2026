# Feeds

Drop a directory here with a `manifest.yaml` and a data file (`.jsonl`,
`.csv`, or `.parquet`) and the replay service will pick it up.

See the top-level `README.md` for the manifest spec.

The example feeds in this directory are synthetic — regenerate them with
`python scripts/generate_example_feeds.py`, or replace them with real data
from `scripts/fetch_real_feeds.py`.
