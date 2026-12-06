"""Bounded, metadata-only discovery. Public evidence excludes private names and IDs."""
import datetime as dt
import json
import os
from pathlib import Path
import re
import urllib.error
import urllib.parse
import urllib.request

from industrial_lakehouse.platforms.api_probe import NoRedirect, normalize_host

PATHS = {
    "catalogs": ("/api/2.1/unity-catalog/catalogs", "catalogs"),
    "schemas": ("/api/2.1/unity-catalog/schemas", "schemas"),
    "volumes": ("/api/2.1/unity-catalog/volumes", "volumes"),
    "workspace": ("/api/2.0/workspace/list", "objects"),
    "warehouses": ("/api/2.0/sql/warehouses", "warehouses"),
    "jobs": ("/api/2.2/jobs/list", "jobs"),
    "clusters": ("/api/2.0/clusters/list", "clusters"),
}
MAX_REQUESTS = 32
MAX_PAGES = 4
MAX_BYTES = 2 * 1024 * 1024
SAFE_CATALOGS = {"workspace", "main", "samples", "system", "hive_metastore"}
SAFE_SCHEMAS = {"default", "information_schema", "industrial_dev"}
SAFE_VOLUME = {"w05_transfer"}
SAFE_ID = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")


def alias(name, allow, prefix, index):
    return name if name in allow else f"{prefix}_{index:02d}"


def enum(value, options):
    return value if isinstance(value, str) and value in options else "OTHER_OR_UNKNOWN"


class Client:
    def __init__(self, host, token, opener=None):
        self.origin = normalize_host(host)
        if not token or not token.isascii() or any(c.isspace() for c in token):
            raise ValueError("invalid_token")
        self.token = token
        self.opener = opener or urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect())
        self.requests = 0

    def get(self, kind, params):
        if self.requests >= MAX_REQUESTS:
            return None, "REQUEST_LIMIT", None
        url = self.origin + PATHS[kind][0]
        if params:
            url += "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(url, method="GET", headers={
            "Authorization": "Bearer " + self.token, "Accept": "application/json"})
        self.requests += 1
        try:
            with self.opener.open(request, timeout=10) as response:
                if response.status != 200:
                    return None, "HTTP_REJECTED", response.status
                data = response.read(MAX_BYTES + 1)
                if len(data) > MAX_BYTES:
                    return None, "RESPONSE_LIMIT", 200
                body = json.loads(data)
                if not isinstance(body, dict):
                    return None, "INVALID_RESPONSE", 200
                return body, "PASS", 200
        except urllib.error.HTTPError as exc:
            return None, {401: "UNAUTHORIZED", 403: "FORBIDDEN", 404: "NOT_AVAILABLE",
                          429: "RATE_LIMITED"}.get(exc.code, "HTTP_REJECTED"), exc.code
        except (OSError, ValueError):
            return None, "NETWORK_OR_RESPONSE_ERROR", None

    def listing(self, kind, **params):
        items, seen = [], set()
        if kind in {"catalogs", "schemas", "volumes"}:
            params["max_results"] = 0
        if kind == "jobs":
            params["limit"] = 25
        status, code = "PAGE_LIMIT", None
        for _ in range(MAX_PAGES):
            body, status, code = self.get(kind, params)
            if status != "PASS":
                break
            # Some empty lists are omitted in REST responses.
            rows = body.get(PATHS[kind][1], [])
            if not isinstance(rows, list) or any(not isinstance(x, dict) for x in rows):
                status = "INVALID_RESPONSE"
                break
            items.extend(rows)
            page = body.get("next_page_token")
            if not page:
                if body.get("has_more"):
                    status = "INCOMPLETE_PAGINATION"
                break
            if not isinstance(page, str) or page in seen:
                status = "INVALID_PAGINATION"
                break
            seen.add(page)
            params["page_token"] = page
            status = "PAGE_LIMIT"
        return items, {"status": status, "http_status": code, "count": len(items)}


def names_valid(rows):
    return all(isinstance(row.get("name"), str) and row["name"] for row in rows)


def discover(client):
    checks = {}
    inventory = []
    catalog_rows, checks["catalogs"] = client.listing("catalogs")
    if not names_valid(catalog_rows):
        checks["catalogs"]["status"] = "INVALID_RESPONSE"
        catalog_rows = []
    for i, cat in enumerate(catalog_rows, 1):
        name = cat["name"]
        entry = {
            "catalog": alias(name, SAFE_CATALOGS, "catalog", i),
            "type": enum(cat.get("catalog_type"), {"MANAGED_CATALOG", "FOREIGN_CATALOG",
                "SYSTEM_CATALOG", "DELTASHARING_CATALOG", "INTERNAL_CATALOG"}),
            "identifier_compatible": bool(SAFE_ID.fullmatch(name)),
            "is_workspace_catalog": cat.get("is_workspace_catalog") is True,
            "schemas": [],
        }
        inventory.append(entry)
        if name in {"system", "samples", "hive_metastore"}:
            entry["schema_listing"] = {"status": "SKIPPED_BUILTIN"}
            continue
        schemas, entry["schema_listing"] = client.listing("schemas", catalog_name=name)
        if not names_valid(schemas):
            entry["schema_listing"]["status"] = "INVALID_RESPONSE"
            continue
        for j, schema in enumerate(schemas, 1):
            sname = schema["name"]
            item = {"schema": alias(sname, SAFE_SCHEMAS, "schema", j)}
            entry["schemas"].append(item)
            if sname == "information_schema":
                item["volume_listing"] = {"status": "SKIPPED_BUILTIN"}
                continue
            volumes, item["volume_listing"] = client.listing(
                "volumes", catalog_name=name, schema_name=sname)
            if not names_valid(volumes):
                item["volume_listing"]["status"] = "INVALID_RESPONSE"
                continue
            item["volumes"] = [
                {"volume": alias(v["name"], SAFE_VOLUME, "volume", k),
                 "type": enum(v.get("volume_type"), {"MANAGED", "EXTERNAL"})}
                for k, v in enumerate(volumes, 1)]
    root, checks["workspace_root"] = client.listing("workspace", path="/")
    warehouses, checks["warehouses"] = client.listing("warehouses")
    _, checks["jobs"] = client.listing("jobs")
    _, checks["clusters"] = client.listing("clusters")
    states = [v["status"] for v in checks.values()]
    for cat in inventory:
        states.append(cat["schema_listing"]["status"])
        states.extend(s["volume_listing"]["status"] for s in cat["schemas"])
    return {
        "status": "PASS" if all(s in {"PASS", "SKIPPED_BUILTIN"} for s in states) else "PARTIAL",
        "checks": checks, "catalog_inventory": inventory,
        "workspace_root_types": {
            k: sum(o.get("object_type") == k for o in root)
            for k in ("DIRECTORY", "NOTEBOOK", "REPO", "FILE", "DASHBOARD")},
        "warehouse_inventory": [
            {"serverless": w.get("enable_serverless_compute") is True,
             "size": enum(w.get("cluster_size"), {"2X-Small", "X-Small", "Small",
                  "Medium", "Large", "X-Large", "2X-Large", "3X-Large", "4X-Large"}),
             "state": enum(w.get("state"), {"STARTING", "RUNNING", "STOPPING",
                  "STOPPED", "DELETING", "DELETED"})}
            for w in warehouses],
        "requests": client.requests, "remote_writes": 0,
        "scope": "visible_metadata_only_root_not_recursive_no_builtin_schema_inventory",
        "permissions_certified": False,
        "free_edition_attested": False,
    }


def main():
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""),
                        os.environ.get("DATABRICKS_TOKEN", ""))
    except ValueError:
        evidence = {"status": "INVALID_CONFIGURATION", "requests": 0, "remote_writes": 0}
    else:
        evidence = discover(client)
    evidence.update({"utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                     "commit": os.environ.get("GITHUB_SHA", "local"),
                     "run_id": os.environ.get("GITHUB_RUN_ID", "local")})
    target = Path(os.environ.get("RUNNER_TEMP", ".")) / "api02-evidence.json"
    target.write_text(json.dumps(evidence, indent=2, sort_keys=True))
    print("DATA_W05_API02=" + json.dumps(evidence, sort_keys=True))
    return 0 if evidence["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
