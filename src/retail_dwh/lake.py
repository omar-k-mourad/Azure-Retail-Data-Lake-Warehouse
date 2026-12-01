"""Where the pipeline reads and writes: a local folder or the ADLS Gen2 lake.

The pipeline addresses everything as ``(zone, relative path)``. Zones are the lake
containers: ``raw``, ``processed``, ``curated`` and ``audit``, plus ``source``, which
plays the shop's own system for the daily replay (``replay.py``). Two layouts exist:

* ``Lake.local(root)``: one folder (``data/lake``). ``raw``, ``processed`` and
  ``curated`` are sub-folders; audit evidence (``reports/``, ``runs/``, ``state/``,
  ``quarantine/``) sits at the root. This is the layout the tests and the local
  scripts have always used.
* ``Lake.adls(account)``: the storage account, one container per zone, accessed
  with Entra ID (managed identity in Azure, ``az login`` on a PC). Nothing is
  downloaded to disk: files are streamed into memory and written back directly.

Both are fsspec filesystems, so the pipeline code is identical for the two.
"""
from __future__ import annotations

from io import BytesIO
import json
from pathlib import Path

import fsspec
import pandas as pd
import pyarrow.parquet as pq

ZONES = ("source", "raw", "processed", "curated", "audit")


class Lake:
    def __init__(self, fs: fsspec.AbstractFileSystem, roots: dict[str, str], description: str):
        self.fs = fs
        self.roots = roots
        self.description = description

    # ------------------------------------------------------------- constructors
    @classmethod
    def local(cls, root: str | Path, audit_dir: str = "") -> "Lake":
        """``audit_dir`` puts audit evidence in its own sub-folder (the Fabric lakehouse
        uses ``audit``); by default it sits at the root, as in ``data/lake``."""
        base = Path(root).resolve()
        base.mkdir(parents=True, exist_ok=True)
        posix = base.as_posix()
        roots = {"source": f"{posix}/source", "raw": f"{posix}/raw", "processed": f"{posix}/processed",
                 "curated": f"{posix}/curated", "audit": f"{posix}/{audit_dir}" if audit_dir else posix}
        return cls(fsspec.filesystem("file", auto_mkdir=True), roots, f"local:{posix}")

    @classmethod
    def adls(cls, account: str, containers: dict[str, str] | None = None) -> "Lake":
        """ADLS Gen2 through adlfs with DefaultAzureCredential (managed identity or az login)."""
        from adlfs import AzureBlobFileSystem  # optional dependency: pip install .[azure]

        names = {zone: zone for zone in ZONES} | (containers or {})
        fs = AzureBlobFileSystem(account_name=account, anon=False, use_listings_cache=False,
                                 skip_instance_cache=True)
        return cls(fs, names, f"adls:{account}")

    # ------------------------------------------------------------- paths
    def url(self, zone: str, rel: str = "") -> str:
        root = self.roots[zone]
        return f"{root}/{rel}".rstrip("/") if rel else root

    def exists(self, zone: str, rel: str) -> bool:
        return self.fs.exists(self.url(zone, rel))

    def glob(self, zone: str, pattern: str) -> list[str]:
        """Relative paths in ``zone`` that match ``pattern``."""
        prefix = self.fs._strip_protocol(self.url(zone)).rstrip("/") + "/"
        found = self.fs.glob(self.url(zone, pattern))
        return sorted(str(p)[len(prefix):] if str(p).startswith(prefix) else str(p) for p in found)

    # ------------------------------------------------------------- bytes and text
    def read_bytes(self, zone: str, rel: str) -> bytes:
        return self.fs.cat_file(self.url(zone, rel))

    def write_bytes(self, zone: str, rel: str, data: bytes) -> None:
        self.fs.pipe_file(self.url(zone, rel), data)

    def read_json(self, zone: str, rel: str) -> dict:
        return json.loads(self.read_bytes(zone, rel)) if self.exists(zone, rel) else {}

    def write_json(self, zone: str, rel: str, payload: dict) -> None:
        self.write_bytes(zone, rel, json.dumps(payload, indent=2, default=str).encode("utf-8"))

    def remove(self, zone: str, rel: str, recursive: bool = False) -> None:
        target = self.url(zone, rel)
        if self.fs.exists(target):
            self.fs.rm(target, recursive=recursive)

    def copy(self, zone: str, src: str, dst: str) -> None:
        """Server-side copy inside one zone; overwrites ``dst``."""
        self.fs.copy(self.url(zone, src), self.url(zone, dst))

    # ------------------------------------------------------------- tables
    def write_frame(self, frame: pd.DataFrame, zone: str, rel_stem: str, file_format: str) -> str:
        """Write ``frame`` as ``<rel_stem>.parquet`` or ``.csv``; return the relative path."""
        if file_format not in ("parquet", "csv"):
            raise ValueError("file_format must be 'parquet' or 'csv'")
        rel = f"{rel_stem}.{file_format}"
        buffer = BytesIO()
        if file_format == "parquet":
            frame.to_parquet(buffer, index=False)
        else:
            frame.to_csv(buffer, index=False)
        self.write_bytes(zone, rel, buffer.getvalue())
        return rel

    def write_csv(self, frame: pd.DataFrame, zone: str, rel: str) -> None:
        self.write_bytes(zone, rel, frame.to_csv(index=False).encode("utf-8"))

    def append_csv(self, frame: pd.DataFrame, zone: str, rel: str) -> None:
        """Append rows; the header is written only when the file is new (like mode='a')."""
        existing = self.read_bytes(zone, rel) if self.exists(zone, rel) else b""
        new = frame.to_csv(index=False, header=not existing).encode("utf-8")
        if existing and not existing.endswith(b"\n"):
            existing += b"\n"
        self.write_bytes(zone, rel, existing + new)

    def read_frame(self, zone: str, rel: str) -> pd.DataFrame:
        data = BytesIO(self.read_bytes(zone, rel))
        return pd.read_parquet(data) if rel.endswith(".parquet") else pd.read_csv(data, low_memory=False)

    def count_rows(self, zone: str, rel: str) -> int:
        """Row count read back from the written file (independent of the in-memory frame)."""
        data = BytesIO(self.read_bytes(zone, rel))
        if rel.endswith(".parquet"):
            return int(pq.ParquetFile(data).metadata.num_rows)
        return int(len(pd.read_csv(data, low_memory=False)))
