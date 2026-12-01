#!/usr/bin/env python3
"""Security tests for the ADLS Gen2 lake: positive AND negative access checks.

S1  storage-account hardening (HTTPS only, TLS 1.2, no public blob access, HNS)
S2  anonymous (no credential) access to curated data is blocked
S3  analyst credential  -> read curated            : ALLOWED
S4  analyst credential  -> write/delete curated    : DENIED
S5  analyst credential  -> read raw/processed/audit: DENIED
S6  (optional) analyst service principal with container-scoped RBAC, same checks

The analyst credential for S3-S5 is a *user-delegation SAS* (signed with an Entra ID
key, not an account key) restricted to container=curated, permissions=read+list,
1-hour expiry. It models the "read-only analyst on Curated" requirement without
needing permission to create users in the university tenant.

S6 runs when ANALYST_SP_TENANT_ID / ANALYST_SP_CLIENT_ID / ANALYST_SP_CLIENT_SECRET
are set (see azure/configure_analyst_acl.ps1). Secrets are read from the environment
only and never written to disk.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import urllib.error
import urllib.parse
import urllib.request

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from azcli import az_json, run_az  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
API_VERSION = "2023-11-03"
PROBE_BLOB = "fact_sales/data.parquet"            # read-only probe (first 1 KiB only)
WRITE_PROBE_BLOB = "_security_probe/write_probe.txt"
DELETE_PROBE_BLOB = "_security_probe/does_not_exist.txt"
DENIED = {401, 403, 404, 409}                      # anonymous / cross-container reads
AUTH_DENIED = {401, 403}                           # write/delete must be refused by authZ


def http(method: str, url: str, headers: dict | None = None, body: bytes | None = None) -> int:
    request = urllib.request.Request(url, method=method, data=body,
                                     headers={"x-ms-version": API_VERSION, **(headers or {})})
    if method == "GET":
        request.add_header("Range", "bytes=0-1023")  # never pull a whole file
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status
    except urllib.error.HTTPError as exc:
        return exc.code


class Suite:
    def __init__(self):
        self.rows = []

    def check(self, test_id: str, name: str, passed: bool, expected: str, actual) -> None:
        self.rows.append({"test_id": test_id, "test": name, "expected": expected,
                          "actual": str(actual), "result": "PASS" if passed else "FAIL"})
        print(f"  [{'PASS' if passed else 'FAIL'}] {test_id} {name}: expected {expected}, got {actual}")

    def access_matrix(self, prefix: str, label: str, base: str, auth: dict, query: str = "") -> None:
        sep = "&" if query else ""
        q = f"?{query}" if query else ""
        def url(container, blob=""):
            path = f"{base}/{container}" + (f"/{blob}" if blob else "")
            return path
        status = http("GET", f"{url('curated')}?restype=container&comp=list&maxresults=5{sep}{query}", auth)
        self.check(f"{prefix}.1", f"{label}: list curated", status == 200, "200", status)
        status = http("GET", f"{url('curated', PROBE_BLOB)}{q}", auth)
        self.check(f"{prefix}.2", f"{label}: read curated blob", status in (200, 206), "200/206", status)
        # SAFETY: write/delete probes only ever touch a dedicated probe blob name, never real
        # data. If a write unexpectedly succeeds, the probe blob is removed again.
        status = http("PUT", f"{url('curated', WRITE_PROBE_BLOB)}{q}",
                      {**auth, "x-ms-blob-type": "BlockBlob", "Content-Length": "5"}, b"probe")
        self.check(f"{prefix}.3", f"{label}: write to curated", status in AUTH_DENIED, "401/403 (denied)", status)
        if status in (200, 201):
            http("DELETE", f"{url('curated', WRITE_PROBE_BLOB)}{q}", auth)
        # Delete of a NON-EXISTENT blob: 403 = no permission (pass); 404 = permission exists (fail).
        status = http("DELETE", f"{url('curated', DELETE_PROBE_BLOB)}{q}", auth)
        self.check(f"{prefix}.4", f"{label}: delete in curated", status in AUTH_DENIED, "401/403 (denied)", status)
        for i, container in enumerate(["raw", "processed", "audit"], start=5):
            status = http("GET", f"{url(container)}?restype=container&comp=list&maxresults=5{sep}{query}", auth)
            self.check(f"{prefix}.{i}", f"{label}: list {container}", status in DENIED, "403 (denied)", status)


def sp_token(tenant: str, client_id: str, secret: str) -> str:
    data = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": client_id,
                                   "client_secret": secret, "scope": "https://storage.azure.com/.default"}).encode()
    with urllib.request.urlopen(f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token", data, timeout=30) as r:
        return json.loads(r.read())["access_token"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--storage-account", default="depiretaildata2026")
    parser.add_argument("--resource-group", default="rg-depi-retail-dev")
    parser.add_argument("--output-dir", default=str(ROOT / "reports" / "security"))
    parser.add_argument("--analyst", action="store_true",
                        help="run as the ANALYST: test the signed-in account's own access "
                             "(run on the analyst's machine after `az login` with the analyst account)")
    args = parser.parse_args()
    base = f"https://{args.storage_account}.blob.core.windows.net"
    suite = Suite()

    if args.analyst:
        who = az_json(["account", "show", "--query", "user.name"]) or "?"
        print(f"ANALYST MODE as {who[:3]}*** (Entra ID token of the signed-in account)")
        token = az_json(["account", "get-access-token", "--resource", "https://storage.azure.com/",
                         "--query", "accessToken"])
        suite.access_matrix("A1", "analyst account (RBAC)", base, {"Authorization": f"Bearer {token}"})
        return finish(suite, args, roles=[], label="analyst")

    print("S1 storage account hardening")
    acct = az_json(["storage", "account", "show", "-n", args.storage_account, "-g", args.resource_group])
    suite.check("S1.1", "HTTPS-only traffic", acct.get("enableHttpsTrafficOnly") is True, "true", acct.get("enableHttpsTrafficOnly"))
    suite.check("S1.2", "Minimum TLS version", acct.get("minimumTlsVersion") == "TLS1_2", "TLS1_2", acct.get("minimumTlsVersion"))
    suite.check("S1.3", "Anonymous blob access disabled", acct.get("allowBlobPublicAccess") is False, "false", acct.get("allowBlobPublicAccess"))
    suite.check("S1.4", "Hierarchical namespace (ADLS Gen2)", acct.get("isHnsEnabled") is True, "true", acct.get("isHnsEnabled"))

    print("S2 anonymous access")
    status = http("GET", f"{base}/curated/{PROBE_BLOB}")
    suite.check("S2.1", "Anonymous read of curated blob", status in DENIED, "401/403/404/409", status)
    status = http("GET", f"{base}/curated?restype=container&comp=list")
    suite.check("S2.2", "Anonymous list of curated", status in DENIED, "401/403/404/409", status)

    print("S3-S5 analyst read-only credential (user-delegation SAS: curated, read+list, 1h)")
    expiry = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%MZ")
    sas = run_az(["storage", "container", "generate-sas", "--account-name", args.storage_account,
                  "--name", "curated", "--permissions", "rl", "--expiry", expiry, "--https-only",
                  "--auth-mode", "login", "--as-user", "--output", "tsv"]).stdout.strip()
    suite.access_matrix("S3", "analyst SAS", base, {}, sas)

    tenant, client, secret = (os.environ.get(k) for k in
                              ("ANALYST_SP_TENANT_ID", "ANALYST_SP_CLIENT_ID", "ANALYST_SP_CLIENT_SECRET"))
    if tenant and client and secret:
        print("S6 analyst service principal (container-scoped Storage Blob Data Reader)")
        token = sp_token(tenant, client, secret)
        suite.access_matrix("S6", "analyst SP (RBAC)", base, {"Authorization": f"Bearer {token}"})
    else:
        print("S6 skipped (ANALYST_SP_* environment variables not set)")

    print("RBAC inventory (storage data-plane roles on the account)")
    roles = az_json(["role", "assignment", "list", "--scope", acct["id"], "--include-inherited",
                     "--query", "[].{principal:principalName, type:principalType, role:roleDefinitionName, scope:scope}"]) or []
    return finish(suite, args, roles, label="admin")


def finish(suite: Suite, args, roles: list, label: str) -> int:
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    frame = pd.DataFrame(suite.rows)
    frame.to_csv(out / f"security_test_{label}_{stamp}.csv", index=False)
    summary = {"executed_at_utc": stamp, "mode": label, "storage_account": args.storage_account,
               "tests": len(frame), "passed": int((frame.result == "PASS").sum()),
               "failed": int((frame.result == "FAIL").sum()),
               "rbac_inventory": [{**r, "principal": (r.get("principal") or "")[:3] + "***"} for r in roles],
               "results": suite.rows}
    (out / f"security_test_{label}_{stamp}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\n{summary['passed']}/{summary['tests']} security tests passed -> {out}")
    return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
