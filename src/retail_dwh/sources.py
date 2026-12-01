"""Where the source CSVs come from.

* ``ZipSource``: the Olist archive on disk (local development and the tests). The
  pipeline lands its CSVs in the lake's ``raw`` zone, as before.
* ``LakeRawSource``: the CSVs already in the ``raw`` container. This is the cloud
  path: the pipeline reads them in place and never writes to ``raw``. When daily
  extracts exist (``raw/extracts/<day>/``, see ``replay.py``), each file is read from
  the newest complete extract that contains it; otherwise the 9 original files at the
  top of ``raw`` are read.

Each source exposes a fingerprint used for idempotency (an unchanged source gives
``SKIPPED_NO_CHANGE``) and the file contents keyed by original file name.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
import zipfile

from .lake import Lake


class ZipSource:
    lands_in_raw = True

    def __init__(self, archive: str | Path):
        self.path = Path(archive)
        self.description = f"archive:{self.path.name}"

    def fingerprint(self) -> str:
        """SHA-256 of the archive file (unchanged from earlier releases, so state stays valid)."""
        if not self.path.exists():
            raise FileNotFoundError(f"Archive not found: {self.path}")
        digest = hashlib.sha256()
        with self.path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def read_files(self) -> dict[str, bytes]:
        files = {}
        with zipfile.ZipFile(self.path) as zf:
            for member in zf.namelist():
                if member.lower().endswith(".csv"):
                    # Keep only the base name: never trust directory parts of ZIP members.
                    files[Path(member).name] = zf.read(member)
        return files


class LakeRawSource:
    lands_in_raw = False

    def __init__(self, lake: Lake):
        self.lake = lake
        self.description = f"{lake.description}/raw"
        self._files: dict[str, bytes] | None = None

    def _select(self) -> dict[str, str]:
        """File name -> path in raw: newest complete extract per file, else the top level."""
        ready = sorted(rel.split("/")[1] for rel in self.lake.glob("raw", "extracts/*/_ready.json"))
        if not ready:
            return {Path(rel).name: rel for rel in self.lake.glob("raw", "*.csv")}
        complete = set(ready)  # an extract without _ready.json may still be being written
        chosen: dict[str, str] = {}
        for rel in self.lake.glob("raw", "extracts/*/*.csv"):  # sorted: older days first
            if rel.split("/")[1] in complete:
                chosen[Path(rel).name] = rel
        self.description = f"{self.lake.description}/raw/extracts/{ready[-1]}"
        return chosen

    def read_files(self) -> dict[str, bytes]:
        if self._files is None:
            self._files = {name: self.lake.read_bytes("raw", rel) for name, rel in self._select().items()}
        return self._files

    def fingerprint(self) -> str:
        """SHA-256 over the name and SHA-256 of every raw CSV, in name order."""
        digest = hashlib.sha256()
        for name, data in sorted(self.read_files().items()):
            digest.update(f"{name}:{hashlib.sha256(data).hexdigest()}\n".encode("utf-8"))
        return digest.hexdigest()
