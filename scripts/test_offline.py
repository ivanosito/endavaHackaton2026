"""Offline test that doesn't require fastapi/uvicorn.

Verifies:
  - Feed/MaterializedFeed loads single-file and multi-file (glob) feeds
  - heapq.merge across feeds delivers events in strict timestamp order
  - start_time filter via bisect works
  - Topic routing in the engine works
"""
import asyncio
import json
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# --- stub missing deps so we don't need pip install ------------------------
import types

# pytz stub
pytz_stub = types.ModuleType("pytz")
class _UTC:
    def localize(self, dt): return dt.replace(tzinfo=timezone.utc)
pytz_stub.UTC = timezone.utc
pytz_stub.timezone = lambda name: _UTC()
sys.modules.setdefault("pytz", pytz_stub)

# pydantic stub
try:
    import pydantic  # noqa
except ImportError:
    pydantic_stub = types.ModuleType("pydantic")
    class BaseModel:
        def __init__(self, **kw):
            # apply class-level defaults first
            for k, v in self.__class__.__dict__.items():
                if k.startswith("_") or callable(v): continue
                if not isinstance(v, (str, int, float, bool, list, dict, type(None))): continue
                setattr(self, k, v)
            # then overrides
            for k, v in kw.items(): setattr(self, k, v)
    pydantic_stub.BaseModel = BaseModel
    sys.modules["pydantic"] = pydantic_stub

# dateutil stub
try:
    import dateutil.parser  # noqa
except ImportError:
    du = types.ModuleType("dateutil")
    dup = types.ModuleType("dateutil.parser")
    def _parse(s):
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    dup.parse = _parse
    du.parser = dup
    sys.modules["dateutil"] = du
    sys.modules["dateutil.parser"] = dup

# yaml stub
try:
    import yaml  # noqa
except ImportError:
    yaml_stub = types.ModuleType("yaml")
    def safe_load(stream):
        import re
        text = stream.read() if hasattr(stream, "read") else stream
        result = {}; current_key = None
        for line in text.splitlines():
            if not line.strip() or line.strip().startswith("#"): continue
            m = re.match(r"^(\w+):\s*(.*)$", line)
            if m and not line.startswith(" "):
                k, v = m.group(1), m.group(2).strip()
                if v == "":
                    current_key = k; result[k] = {}
                else:
                    val = v.strip('"\'')
                    if val.lower() == "true": val = True
                    elif val.lower() == "false": val = False
                    elif val.isdigit(): val = int(val)
                    result[k] = val; current_key = None
            elif line.startswith("  ") and current_key:
                m2 = re.match(r"^\s+(\w+):\s*(.*)$", line)
                if m2:
                    result[current_key][m2.group(1)] = m2.group(2).strip().strip('"\'')
        return result
    yaml_stub.safe_load = safe_load
    sys.modules["yaml"] = yaml_stub

from src.manifest import Manifest
from src.loader import load_feed, MaterializedFeed
from src.replay import ReplayEngine


FEEDS = ROOT / "feeds"


def make_multifile_feed():
    """Split taxi_trips data into 3 jsonl files and use a glob to load them."""
    src = FEEDS / "taxi_trips" / "data.jsonl"
    tgt = FEEDS / "_test_multifile"
    if tgt.exists(): shutil.rmtree(tgt)
    tgt.mkdir()
    with open(src) as f:
        lines = f.readlines()
    chunk = len(lines) // 3
    for i in range(3):
        part = lines[i*chunk : (i+1)*chunk if i < 2 else len(lines)]
        with open(tgt / f"part_{i:02d}.jsonl", "w") as f:
            f.writelines(part)
    # Manifest with a glob
    (tgt / "manifest.yaml").write_text(
        "name: _test_multifile\n"
        "timestamp_field: pickup_datetime\n"
        "timestamp_format: iso8601\n"
        "timezone: UTC\n"
        "file: part_*.jsonl\n"
        "description: \"glob test feed\"\n"
    )
    return tgt


async def main():
    engine = ReplayEngine()

    # Load standard feeds
    feed_dirs = [d for d in sorted(FEEDS.iterdir())
                 if d.is_dir() and (d / "manifest.yaml").exists()
                 and not d.name.startswith("_test")]
    for fd in feed_dirs:
        m = Manifest.from_dir(fd)
        engine.add_feed(load_feed(fd, m))

    # Add the multifile glob test feed
    multifile_dir = make_multifile_feed()
    m = Manifest.from_dir(multifile_dir)
    multifile_feed = load_feed(multifile_dir, m)
    assert isinstance(multifile_feed, MaterializedFeed)
    assert len(multifile_feed.metadata["files"]) == 3, \
        f"expected 3 files, got {multifile_feed.metadata['files']}"
    print(f"multifile feed loaded: {multifile_feed.metadata['event_count']} events from {multifile_feed.metadata['files']}")
    engine.add_feed(multifile_feed)

    # Test 1: full replay at very high speed
    engine.set_speed(60000)
    received = {"all": 0, "taxi_trips": 0, "events": 0, "_test_multifile": 0}
    qs = {name: engine.subscribe(name) for name in received}

    async def drain(name, q):
        try:
            while True:
                evt = await asyncio.wait_for(q.get(), timeout=2.0)
                received[name] += 1
                # Verify event has both injected fields
                assert "_feed" in evt and "_ts" in evt
        except asyncio.TimeoutError:
            return

    consumers = [asyncio.create_task(drain(n, q)) for n, q in qs.items()]
    t0 = time.perf_counter()
    engine.start()
    await asyncio.gather(*consumers)
    elapsed = time.perf_counter() - t0
    print(f"\nTest 1: full replay in {elapsed:.2f}s")
    print(f"  received: {received}")

    total = sum(f.metadata["event_count"] for f in engine.feeds.values())
    assert received["all"] == total, f"all-feed mismatch: {received['all']} vs {total}"
    assert received["taxi_trips"] == engine.feeds["taxi_trips"].metadata["event_count"]
    assert received["_test_multifile"] == engine.feeds["_test_multifile"].metadata["event_count"]
    print("  topic routing OK, all-feed count OK")

    # Test 2: ordering guarantee — collect all events from /feed/all and verify sorted
    engine2 = ReplayEngine()
    for fd in feed_dirs:
        engine2.add_feed(load_feed(fd, Manifest.from_dir(fd)))
    engine2.set_freed_speed = None  # noop
    engine2.set_speed(100000)
    q_all = engine2.subscribe("all")
    collected = []

    async def collect_all():
        try:
            while True:
                evt = await asyncio.wait_for(q_all.get(), timeout=2.0)
                collected.append(evt["_ts"])
        except asyncio.TimeoutError:
            return

    task = asyncio.create_task(collect_all())
    engine2.start()
    await task
    assert collected == sorted(collected), "events not in timestamp order!"
    print(f"\nTest 2: ordering — {len(collected)} events strictly sorted by _ts")

    # Test 3: start_time filter
    engine3 = ReplayEngine()
    for fd in feed_dirs:
        engine3.add_feed(load_feed(fd, Manifest.from_dir(fd)))
    engine3.set_speed(100000)

    cutoff = datetime(2024, 11, 12, 19, 0, 0, tzinfo=timezone.utc)
    q_all = engine3.subscribe("all")
    received_count = 0

    async def count():
        nonlocal received_count
        try:
            while True:
                evt = await asyncio.wait_for(q_all.get(), timeout=2.0)
                ts = datetime.fromisoformat(evt["_ts"])
                assert ts >= cutoff, f"event before cutoff: {ts}"
                received_count += 1
        except asyncio.TimeoutError:
            return

    task = asyncio.create_task(count())
    engine3.start(start_time=cutoff)
    await task
    print(f"\nTest 3: start_time filter — received {received_count} events, all >= {cutoff.isoformat()}")
    assert received_count > 0

    # Cleanup
    shutil.rmtree(multifile_dir)
    print("\nALL TESTS PASSED")


asyncio.run(main())
