"""API-05: exact certified artifact, manifest-last create-only Files API transfer."""
from collections import Counter
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile

from industrial_lakehouse.platforms.api_probe import NoRedirect, normalize_host
from industrial_lakehouse.platforms.api_provision import Blocked
from industrial_lakehouse.platforms.portable_snapshot import validate_entry, validate_evidence

ARTIFACT = 16004717611
ARCHIVE_SHA = "d404ff289df4fbbc90eeabc9b7bd60e5acb1ef5a16d7da781917909b9b10f6ac"
MANIFEST_SHA = "5ef6a9d851843ea72be44bd8935f0d999d2b0979f7abd2c3702afb8fa35a3a33"
ROOT = "/Volumes/workspace/industrial_dev/w05_transfer/q04-snapshot"
MANIFEST = "snapshot-manifest.json"
MAX_BYTES = 32 * 1024 * 1024
MAX_FILES = 500


def sha(data):
    return hashlib.sha256(data).hexdigest()


def safe_path(name):
    p = PurePosixPath(name)
    if (not name or p.is_absolute() or str(p) != name
            or any(x in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_.=-]+", x)
                   for x in p.parts)):
        raise Blocked("UNSAFE_PACKAGE_PATH")
    return p


def unpack(archive, directory):
    if archive.stat().st_size > MAX_BYTES or sha(archive.read_bytes()) != ARCHIVE_SHA:
        raise Blocked("ARCHIVE_DIGEST_MISMATCH")
    with zipfile.ZipFile(archive) as z:
        seen = set()
        total = 0
        for info in z.infolist():
            if info.is_dir():
                continue
            path = safe_path(info.filename)
            if path in seen or len(seen) >= MAX_FILES:
                raise Blocked("DUPLICATE_OR_EXCESS_FILES")
            if (info.external_attr >> 16) & 0o170000 == 0o120000:
                raise Blocked("UNSAFE_PACKAGE_LINK")
            seen.add(path)
            total += info.file_size
            if total > MAX_BYTES:
                raise Blocked("PACKAGE_SIZE_LIMIT")
            dest = directory / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(z.read(info))
    return total


def certified_inventory(directory):
    manifest_bytes = (directory / MANIFEST).read_bytes()
    if sha(manifest_bytes) != MANIFEST_SHA:
        raise Blocked("MANIFEST_DIGEST_MISMATCH")
    m = json.loads(manifest_bytes)
    entries = m["tables"]
    keys = {(x["layer"], x["dataset"]) for x in entries}
    if (m["schema_version"] != 1 or m["scope"] != "q04_dev_snapshot"
            or len(entries) != 47 or len(keys) != 47
            or Counter(x[0] for x in keys) != {"bronze": 1, "silver": 21, "gold": 25}):
        raise Blocked("TABLE_INVENTORY_MISMATCH")
    validate_evidence(directory, m)
    hashes = {}
    for e in entries:
        validate_entry(directory, e)
        for name, digest in e["files"].items():
            safe_path(name)
            if name in hashes:
                raise Blocked("DUPLICATE_MANIFEST_FILE")
            hashes[name] = digest
    parquet_count = len(hashes)
    for name, digest in m["source_evidence"].items():
        safe_path(name)
        if name in hashes:
            raise Blocked("DUPLICATE_MANIFEST_FILE")
        hashes[name] = digest
    hashes[MANIFEST] = MANIFEST_SHA
    for name, digest in hashes.items():
        if sha((directory / name).read_bytes()) != digest:
            raise Blocked("CERTIFIED_FILE_DIGEST_MISMATCH")
    return hashes, parquet_count, len(m["source_evidence"])


class Files:
    def __init__(self, host, token):
        self.origin = normalize_host(host)
        if not token or not token.isascii() or any(c.isspace() for c in token):
            raise Blocked("INVALID_TOKEN")
        self.token = token
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        self.requests = 0
        self.puts = 0

    def call(self, method, kind, relative="", data=None, missing=False, query=""):
        if kind not in {"files", "directories"} or method not in {"GET", "PUT"}:
            raise Blocked("INVALID_OPERATION")
        if relative:
            safe_path(relative)
        if self.requests >= 2000:
            raise Blocked("REQUEST_LIMIT")
        url = self.origin + "/api/2.0/fs/" + kind + urllib.parse.quote(
            ROOT + ("/" + relative if relative else ""), safe="/")
        if query:
            url += "?" + query
        req = urllib.request.Request(url, data=data, method=method,
            headers={"Authorization": "Bearer " + self.token,
                     "Content-Type": "application/octet-stream"})
        self.requests += 1
        self.puts += method == "PUT"
        try:
            with self.opener.open(req, timeout=20) as response:
                if response.status != (204 if method == "PUT" else 200):
                    raise Blocked("UNEXPECTED_HTTP_STATUS")
                body = response.read(MAX_BYTES + 1)
                if len(body) > MAX_BYTES:
                    raise Blocked("RESPONSE_LIMIT")
                return body
        except urllib.error.HTTPError as exc:
            if missing and exc.code == 404:
                return None
            raise Blocked("HTTP_" + str(exc.code)) from None
        except (OSError, ValueError):
            raise Blocked("NETWORK_OR_RESPONSE_ERROR") from None

    def mkdir(self, relative):
        self.call("PUT", "directories", relative, data=b"")

    def read(self, relative):
        return self.call("GET", "files", relative, missing=True)

    def write(self, relative, data):
        self.call("PUT", "files", relative, data=data, query="overwrite=false")

    def listing(self, relative):
        body = json.loads(self.call("GET", "directories", relative))
        if body.get("next_page_token"):
            raise Blocked("DIRECTORY_PAGE_LIMIT")
        entries = body.get("contents", [])
        if not isinstance(entries, list):
            raise Blocked("INVALID_DIRECTORY_LIST")
        result = {}
        for item in entries:
            name = item["name"]
            safe_path(name)
            if "/" in name or name in result or type(item.get("is_directory")) is not bool:
                raise Blocked("INVALID_DIRECTORY_ENTRY")
            result[name] = item["is_directory"]
        return result


def expected_directories(hashes):
    result = {"": {}}
    for relative in hashes:
        path = safe_path(relative)
        for i, part in enumerate(path.parts):
            parent = "/".join(path.parts[:i])
            is_dir = i < len(path.parts) - 1
            children = result.setdefault(parent, {})
            if part in children and children[part] != is_dir:
                raise Blocked("PATH_TYPE_CONFLICT")
            children[part] = is_dir
            if is_dir:
                result.setdefault("/".join(path.parts[:i + 1]), {})
    return result


def ensure_file(client, directory, name, checksum, report):
    data = (directory / name).read_bytes()
    if sha(data) != checksum:
        raise Blocked("LOCAL_FILE_CHANGED")
    current = client.read(name)
    if current is None:
        client.write(name, data)
        report["files_uploaded"] += 1
        report["bytes_uploaded"] += len(data)
        current = client.read(name)
    else:
        report["files_reused"] += 1
    if current is None or sha(current) != checksum:
        raise Blocked("REMOTE_FILE_DIGEST_MISMATCH")
    report["files_verified"] += 1
    report["bytes_verified"] += len(current)


def transfer(client, directory, hashes, report):
    dirs = expected_directories(hashes)
    report["stage"] = "directories"
    for relative in sorted(dirs, key=lambda p: (p.count("/"), p)):
        client.mkdir(relative)
    report["stage"] = "preflight_inventory"
    for relative, expected in dirs.items():
        actual = client.listing(relative)
        if any(name not in expected or expected[name] != kind for name, kind in actual.items()):
            raise Blocked("UNEXPECTED_REMOTE_CONTENT")
    report["stage"] = "certified_files"
    for name in sorted(hashes.keys() - {MANIFEST}):
        ensure_file(client, directory, name, hashes[name], report)
    report["stage"] = "manifest_last"
    ensure_file(client, directory, MANIFEST, hashes[MANIFEST], report)
    report["stage"] = "final_inventory"
    for relative, expected in dirs.items():
        if client.listing(relative) != expected:
            raise Blocked("REMOTE_INVENTORY_MISMATCH")
    report.update(status="PASS", stage="complete", directories_verified=len(dirs),
                  manifest_uploaded_last=True, exact_remote_inventory=True)


def main():
    report = {"status": "BLOCKED", "stage": "local_archive", "artifact_id": ARTIFACT,
              "archive_sha256": ARCHIVE_SHA, "manifest_sha256": MANIFEST_SHA,
              "volume_path": ROOT, "files_uploaded": 0, "files_reused": 0,
              "files_verified": 0, "bytes_uploaded": 0, "bytes_verified": 0,
              "compute_started": False, "tables_created": 0, "overwrite": False}
    client = None
    try:
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            report["archive_uncompressed_bytes"] = unpack(
                Path(os.environ["Q04_ARCHIVE"]), directory)
            hashes, parquet, evidence = certified_inventory(directory)
            report.update(tables=47, parquet_files=parquet, source_evidence_files=evidence,
                          files_expected=len(hashes), local_integrity="PASS")
            client = Files(os.environ.get("DATABRICKS_HOST", ""),
                           os.environ.get("DATABRICKS_TOKEN", ""))
            transfer(client, directory, hashes, report)
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, TypeError, KeyError, zipfile.BadZipFile):
        report["reason"] = "LOCAL_OR_RESPONSE_ERROR"
    report.update(requests=client.requests if client else 0,
                  put_requests=client.puts if client else 0,
                  commit=os.environ.get("GITHUB_SHA", "local"),
                  run_id=os.environ.get("GITHUB_RUN_ID", "local"),
                  utc=dt.datetime.now(dt.timezone.utc).isoformat())
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api05-evidence.json").write_text(
        json.dumps(report, sort_keys=True, indent=2))
    print("DATA_W05_API05=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
