"""Feed manifest spec.

Each feed directory must contain a manifest.yaml conforming to this schema.

`file` is a glob pattern relative to the feed directory. Multiple files
matched by the glob are concatenated (then sorted by timestamp).

If `streaming: true`, the feed is read incrementally from Parquet files
via pyarrow.dataset, using ~constant memory regardless of size. Streaming
is only supported for .parquet files; the data must already be sorted by
the timestamp column within each file.
"""
from pydantic import BaseModel
from typing import Optional
from pathlib import Path
import yaml


class LocationFields(BaseModel):
    lat_field: str
    lon_field: str


class Manifest(BaseModel):
    name: str
    timestamp_field: str
    # "iso8601" | "epoch_seconds" | "epoch_millis" | strptime pattern
    timestamp_format: str = "iso8601"
    # IANA timezone name. Applied only when timestamp values are naive.
    timezone: str = "America/New_York"
    location: Optional[LocationFields] = None
    description: str = ""
    # Glob pattern (relative to feed dir) matching one or more data files.
    # Supported extensions: .jsonl, .csv, .parquet
    file: str = "data.jsonl"
    # If true, stream from Parquet files instead of materializing in memory.
    # Requires file pattern to match .parquet files and data to be sorted
    # by timestamp within each file.
    streaming: bool = False
    # Optional: batch size when streaming Parquet (rows per chunk).
    streaming_batch_size: int = 10_000

    @classmethod
    def from_dir(cls, feed_dir: Path) -> "Manifest":
        with open(feed_dir / "manifest.yaml") as f:
            data = yaml.safe_load(f)
        return cls(**data)
