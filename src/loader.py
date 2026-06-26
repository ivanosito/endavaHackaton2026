"""Feed loader.

Defines the Feed abstraction returned to the engine. Two implementations:

- MaterializedFeed: loads all rows into memory at startup. Sorts once.
  Supports JSONL, CSV, and Parquet. Supports globs across multiple files.

- StreamingFeed: parquet-only. Iterates row groups on demand via
  pyarrow.dataset. Constant memory regardless of dataset size. Requires
  each file to be internally sorted by the timestamp column.

Both expose the same interface:

    feed.metadata -> dict
    feed.iter_events(start_time: datetime | None) -> Iterator[(datetime, dict)]
"""
from __future__ import annotations

import csv
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator, Optional

import pytz
from dateutil import parser as dateparser

from .manifest import Manifest

log = logging.getLogger(__name__)


# --- timestamp parsing ------------------------------------------------------

def parse_timestamp(value: Any, fmt: str, tz: str) -> datetime:
    if fmt == "iso8601":
        dt = dateparser.parse(str(value))
    elif fmt == "epoch_seconds":
        dt = datetime.fromtimestamp(float(value), tz=pytz.UTC)
    elif fmt == "epoch_millis":
        dt = datetime.fromtimestamp(float(value) / 1000, tz=pytz.UTC)
    else:
        dt = datetime.strptime(str(value), fmt)
    if dt.tzinfo is None:
        dt = pytz.timezone(tz).localize(dt)
    return dt.astimezone(pytz.UTC)


# --- file readers (materialized mode) ---------------------------------------

def _read_rows(path: Path) -> list[dict]:
    ext = path.suffix.lower()
    if ext == ".jsonl":
        rows = []
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
        return rows
    if ext == ".csv":
        with open(path) as f:
            return list(csv.DictReader(f))
    if ext == ".parquet":
        import pyarrow.parquet as pq

        return pq.read_table(path).to_pylist()
    raise ValueError(f"Unsupported file type: {ext}")


def _expand_glob(feed_dir: Path, pattern: str) -> list[Path]:
    files = sorted(feed_dir.glob(pattern))
    if not files:
        raise FileNotFoundError(
            f"No files matched pattern {pattern!r} in {feed_dir}"
        )
    return files


# --- Feed abstraction -------------------------------------------------------

class Feed:
    """Common interface."""

    name: str
    metadata: dict

    def iter_events(
        self, start_time: Optional[datetime] = None
    ) -> Iterator[tuple[datetime, dict]]:
        raise NotImplementedError


class MaterializedFeed(Feed):
    def __init__(self, name: str, events: list[tuple[datetime, dict]], metadata: dict):
        self.name = name
        self._events = events
        self.metadata = metadata

    def iter_events(self, start_time=None):
        if start_time is None:
            yield from self._events
            return
        import bisect
        # Binary search to skip events before start_time.
        keys = [e[0] for e in self._events]
        idx = bisect.bisect_left(keys, start_time)
        yield from self._events[idx:]


class StreamingFeed(Feed):
    def __init__(self, name: str, manifest: Manifest, feed_dir: Path, metadata: dict):
        self.name = name
        self.manifest = manifest
        self.feed_dir = feed_dir
        self.metadata = metadata

    def iter_events(self, start_time=None):
        import pyarrow.dataset as ds

        files = _expand_glob(self.feed_dir, self.manifest.file)
        dataset = ds.dataset([str(p) for p in files], format="parquet")

        ts_field = self.manifest.timestamp_field
        fmt = self.manifest.timestamp_format
        tz = self.manifest.timezone

        # Try a dataset-level filter so pyarrow can skip whole row groups
        # whose statistics fall below the threshold. If the column is a
        # string or something exotic, fall back to a Python-side filter.
        filt = None
        if start_time is not None:
            try:
                filt = ds.field(ts_field) >= start_time
            except Exception:
                filt = None

        batches = dataset.to_batches(
            batch_size=self.manifest.streaming_batch_size,
            filter=filt,
        )

        feed_name = self.name
        for batch in batches:
            for row in batch.to_pylist():
                raw = row.get(ts_field)
                if raw is None:
                    continue
                try:
                    ts = parse_timestamp(raw, fmt, tz)
                except Exception:
                    continue
                if start_time is not None and ts < start_time:
                    continue
                event = dict(row)
                event["_feed"] = feed_name
                event["_ts"] = ts.isoformat()
                yield ts, event


# --- factory ----------------------------------------------------------------

def load_feed(feed_dir: Path, manifest: Manifest) -> Feed:
    """Build a Feed object for the given directory, materialized or streaming."""
    if manifest.streaming:
        return _build_streaming(feed_dir, manifest)
    return _build_materialized(feed_dir, manifest)


def _build_materialized(feed_dir: Path, manifest: Manifest) -> MaterializedFeed:
    files = _expand_glob(feed_dir, manifest.file)
    all_rows: list[dict] = []
    for path in files:
        all_rows.extend(_read_rows(path))

    events: list[tuple[datetime, dict]] = []
    skipped = 0
    for row in all_rows:
        raw = row.get(manifest.timestamp_field)
        if raw is None or raw == "":
            skipped += 1
            continue
        try:
            ts = parse_timestamp(raw, manifest.timestamp_format, manifest.timezone)
        except Exception:
            skipped += 1
            continue
        event = dict(row)
        event["_feed"] = manifest.name
        event["_ts"] = ts.isoformat()
        events.append((ts, event))

    events.sort(key=lambda x: x[0])
    if skipped:
        log.warning("Feed %s: skipped %d rows with bad/missing timestamps",
                    manifest.name, skipped)

    metadata = {
        "name": manifest.name,
        "description": manifest.description,
        "event_count": len(events),
        "time_range": (
            [events[0][0].isoformat(), events[-1][0].isoformat()]
            if events else None
        ),
        "has_location": manifest.location is not None,
        "mode": "materialized",
        "files": [str(p.relative_to(feed_dir)) for p in files],
    }
    return MaterializedFeed(manifest.name, events, metadata)


def _build_streaming(feed_dir: Path, manifest: Manifest) -> StreamingFeed:
    import pyarrow.dataset as ds

    files = _expand_glob(feed_dir, manifest.file)
    bad = [p for p in files if p.suffix.lower() != ".parquet"]
    if bad:
        raise ValueError(
            f"Streaming mode supports only .parquet files; got: {bad}"
        )

    dataset = ds.dataset([str(p) for p in files], format="parquet")
    # Fast row count from Parquet metadata (no data read).
    try:
        row_count = dataset.count_rows()
    except Exception:
        row_count = None

    metadata = {
        "name": manifest.name,
        "description": manifest.description,
        "event_count": row_count,
        "time_range": None,  # not eagerly computed in streaming mode
        "has_location": manifest.location is not None,
        "mode": "streaming",
        "files": [str(p.relative_to(feed_dir)) for p in files],
    }
    return StreamingFeed(manifest.name, manifest, feed_dir, metadata)
