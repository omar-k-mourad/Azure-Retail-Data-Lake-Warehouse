"""Minimal Databricks REST helper authenticated with the signed-in Entra identity (no PAT tokens)."""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_json  # noqa: E402

DATABRICKS_RESOURCE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"  # Azure Databricks first-party app id


class Databricks:
    def __init__(self, resource_group: str = "rg-depi-retail-dev", workspace: str = "dbw-depi-retail"):
        ws = az_json(["databricks", "workspace", "show", "-g", resource_group, "-n", workspace,
                      "--query", "{url:workspaceUrl, id:id}"])
        self.host = f"https://{ws['url']}"
        self.resource_id = ws["id"]
        self._token = az_json(["account", "get-access-token", "--resource", DATABRICKS_RESOURCE,
                               "--query", "accessToken"])

    def call(self, method: str, path: str, body: dict | None = None, ok404: bool = False):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.host + path, data=data, method=method, headers={
            "Authorization": f"Bearer {self._token}", "X-Databricks-Azure-Workspace-Resource-Id": self.resource_id,
            "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                raw = resp.read()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")
            if ok404 and exc.code == 404:
                return None
            raise RuntimeError(f"{method} {path} -> {exc.code}: {detail[:500]}") from None
