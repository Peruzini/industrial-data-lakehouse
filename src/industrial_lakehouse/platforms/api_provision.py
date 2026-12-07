"""API-03: create-only deployment to an isolated synthetic workspace."""
import base64
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import urllib.error
import urllib.parse
import urllib.request

from industrial_lakehouse.platforms.api_probe import NoRedirect, normalize_host

PIN = "8c2c596bc6a466572a6a8d3cec3d67ea414f235f"
ROOT = "/Shared/terranova-w05-8c2c596"
SCHEMA = "workspace.industrial_dev"
VOLUME = SCHEMA + ".w05_transfer"
UC = "/api/2.1/unity-catalog/"
WS = "/api/2.0/workspace/"
NOTEBOOKS = ("01_managed_smoke", "02_migrate_release", "03_native_gold")


class Blocked(Exception):
    pass


class Client:
    def __init__(self, host, token):
        self.origin = normalize_host(host)
        if not token or not token.isascii() or any(c.isspace() for c in token):
            raise Blocked("INVALID_TOKEN")
        self.token = token
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        self.requests = 0
        self.writes = 0

    def call(self, method, path, params=None, payload=None, missing=False):
        if self.requests >= 400:
            raise Blocked("REQUEST_LIMIT")
        url = self.origin + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(url, data=data, method=method,
            headers={"Authorization": "Bearer " + self.token,
                     "Content-Type": "application/json", "Accept": "application/json"})
        self.requests += 1
        if method == "POST":
            self.writes += 1
        try:
            with self.opener.open(req, timeout=15) as response:
                raw = response.read(2 * 1024 * 1024 + 1)
                if len(raw) > 2 * 1024 * 1024:
                    raise Blocked("RESPONSE_LIMIT")
                body = json.loads(raw) if raw else {}
                if not isinstance(body, dict):
                    raise Blocked("INVALID_RESPONSE")
                return body
        except urllib.error.HTTPError as exc:
            if missing and exc.code == 404:
                return None
            raise Blocked("HTTP_" + str(exc.code)) from None
        except (OSError, ValueError):
            raise Blocked("NETWORK_OR_RESPONSE_ERROR") from None


def ensure_uc(client, kind, full_name, payload, expected):
    path = UC + kind + "/" + full_name
    obj = client.call("GET", path, missing=True)
    created = obj is None
    if created:
        client.call("POST", UC + kind, payload=payload)
        obj = client.call("GET", path)
    if any(obj.get(k) != v for k, v in expected.items()):
        raise Blocked("UC_METADATA_MISMATCH")
    return "CREATED_VERIFIED" if created else "EXISTING_VERIFIED"


def ensure_dir(client, path):
    client.call("POST", WS + "mkdirs", payload={"path": path})


def ensure_object(client, path, data, notebook):
    params = {"path": path}
    state = client.call("GET", WS + "get-status", params, missing=True)
    created = state is None
    fmt = "SOURCE" if notebook else "AUTO"
    if created:
        body = {"path": path, "format": fmt, "overwrite": False,
                "content": base64.b64encode(data).decode("ascii")}
        if notebook:
            body["language"] = "PYTHON"
        client.call("POST", WS + "import", payload=body)
    # Export read-back also checks existing objects; never overwrite.
    exported = client.call("GET", WS + "export",
                           {"path": path, "format": fmt})
    try:
        actual = base64.b64decode(exported["content"], validate=True)
    except (KeyError, ValueError, TypeError):
        raise Blocked("INVALID_EXPORT") from None
    if notebook:
        state = client.call("GET", WS + "get-status", params)
        if state.get("object_type") != "NOTEBOOK" or state.get("language") != "PYTHON":
            raise Blocked("NOTEBOOK_TYPE_MISMATCH")
        # Source export can normalize line endings and terminal newline.
        match = actual.replace(b"\r\n", b"\n").rstrip(b"\n") == data.replace(
            b"\r\n", b"\n").rstrip(b"\n")
    else:
        match = actual == data
    if not match:
        raise Blocked("CONTENT_MISMATCH")
    return "CREATED_VERIFIED" if created else "EXISTING_VERIFIED"


def pinned_sources():
    paths = subprocess.check_output(
        ["git", "ls-tree", "-r", "--name-only", PIN, "--", "src/industrial_lakehouse",
         "notebooks/databricks"], text=True).splitlines()
    modules = [p for p in paths if p.startswith("src/industrial_lakehouse/") and p.endswith(".py")]
    notebooks = [f"notebooks/databricks/{n}.py" for n in NOTEBOOKS]
    if not 1 <= len(modules) <= 100 or any(p not in paths for p in notebooks):
        raise Blocked("PINNED_INVENTORY_INVALID")
    return [(p, subprocess.check_output(["git", "show", PIN + ":" + p]))
            for p in modules + notebooks]


def provision(client, sources, report):
    report["stage"] = "schema"
    report["schema"] = ensure_uc(client, "schemas", SCHEMA,
        {"name": "industrial_dev", "catalog_name": "workspace",
         "comment": "TerraNova synthetic portfolio DEV"},
        {"name": "industrial_dev", "catalog_name": "workspace"})
    report["stage"] = "volume"
    report["volume"] = ensure_uc(client, "volumes", VOLUME,
        {"name": "w05_transfer", "catalog_name": "workspace",
         "schema_name": "industrial_dev", "volume_type": "MANAGED"},
        {"name": "w05_transfer", "catalog_name": "workspace",
         "schema_name": "industrial_dev", "volume_type": "MANAGED"})
    report["stage"] = "workspace_directories"
    dirs = sorted({str(Path(p).parent) for p, _ in sources})
    ensure_dir(client, ROOT)
    for directory in dirs:
        ensure_dir(client, ROOT + "/" + directory)
    report["stage"] = "python_modules"
    for path, data in sources:
        notebook = path.startswith("notebooks/")
        if notebook:
            report["stage"] = "notebooks"
        target = ROOT + "/" + (path[:-3] if notebook else path)
        state = ensure_object(client, target, data, notebook)
        if notebook:
            report["notebooks"][Path(path).stem] = state
        else:
            report["modules_verified"] += 1
            report["modules_created"] += state == "CREATED_VERIFIED"
    report["stage"] = "complete"


def main():
    report = {"status": "BLOCKED", "stage": "preflight", "source_commit": PIN,
              "workspace_path": ROOT, "schema_name": SCHEMA, "volume_name": VOLUME,
              "schema": "PENDING", "volume": "PENDING", "notebooks": {},
              "modules_verified": 0, "modules_created": 0, "compute_started": False}
    client = None
    try:
        sources = pinned_sources()
        report["modules_expected"] = len(sources) - len(NOTEBOOKS)
        client = Client(os.environ.get("DATABRICKS_HOST", ""),
                        os.environ.get("DATABRICKS_TOKEN", ""))
        provision(client, sources, report)
        report["status"] = "PASS"
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, subprocess.SubprocessError):
        report["reason"] = "LOCAL_OR_CONFIGURATION_ERROR"
    report.update({"requests": client.requests if client else 0,
                   "post_requests": client.writes if client else 0,
                   "commit": os.environ.get("GITHUB_SHA", "local"),
                   "run_id": os.environ.get("GITHUB_RUN_ID", "local"),
                   "utc": dt.datetime.now(dt.timezone.utc).isoformat()})
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api03-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API03=" + json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
