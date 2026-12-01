"""Locate and invoke the Azure CLI portably (Windows az.cmd or az on PATH)."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path

_WINDOWS_DEFAULTS = [
    Path(r"C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.cmd"),
    Path(r"C:\Program Files (x86)\Microsoft SDKs\Azure\CLI2\wbin\az.cmd"),
]


def az_executable() -> str:
    override = os.environ.get("AZ_CLI_PATH")
    if override and Path(override).exists():
        return override
    found = shutil.which("az") or shutil.which("az.cmd")
    if found:
        return found
    for candidate in _WINDOWS_DEFAULTS:
        if candidate.exists():
            return str(candidate)
    raise RuntimeError("Azure CLI (az) was not found. Install it (winget install Microsoft.AzureCLI) "
                       "or set AZ_CLI_PATH.")


def az_command() -> list[str]:
    """Command prefix for invoking az without going through cmd.exe.

    On Windows `az` is a .cmd wrapper; cmd.exe mangles arguments containing
    ( ) & | < > ^ (JMESPath queries, SAS tokens). The MSI ships its own Python, so we
    call `python -IBm azure.cli` directly, exactly what az.cmd does internally.
    """
    exe = Path(az_executable())
    if exe.suffix.lower() == ".cmd":
        bundled = exe.parent.parent / "python.exe"
        if bundled.exists():
            return [str(bundled), "-IBm", "azure.cli"]
    return [str(exe)]


def run_az(args: list[str], retries: int = 0, check: bool = True,
           backoff_seconds: float = 3.0) -> subprocess.CompletedProcess:
    """Run an az command; retry transient failures with linear backoff."""
    attempt = 0
    while True:
        result = subprocess.run([*az_command(), *args, "--only-show-errors"],
                                capture_output=True, text=True, encoding="utf-8",
                                errors="replace", check=False)
        if result.returncode == 0 or attempt >= retries:
            break
        attempt += 1
        time.sleep(backoff_seconds * attempt)
    if check and result.returncode != 0:
        raise RuntimeError(f"az {' '.join(args[:3])} failed: {(result.stderr or result.stdout).strip()}")
    return result


def az_json(args: list[str], retries: int = 0):
    out = run_az([*args, "--output", "json"], retries=retries).stdout.strip()
    return json.loads(out) if out else None
