"""API-01: bounded read-only HTTPS identity probe with sanitized evidence."""
import datetime as dt
import json
import os
from pathlib import Path
import re
import urllib.error
import urllib.parse
import urllib.request

ENDPOINT = "/api/2.0/preview/scim/v2/Me"
MAX_BYTES = 65536
HOST_PATTERN = re.compile(
    r"(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+(?:cloud\.databricks\.com|"
    r"azuredatabricks\.net|gcp\.databricks\.com)", re.ASCII
)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def normalize_host(value):
    parts = urllib.parse.urlsplit(value.strip())
    if (parts.scheme != "https" or not HOST_PATTERN.fullmatch(parts.netloc)
            or parts.path not in ("", "/") or parts.query or parts.fragment
            or parts.username or parts.password):
        raise ValueError("invalid_workspace_origin")
    return "https://" + parts.netloc


def result(status, *, http_status=None, identity_verified=False):
    return {"status": status, "http_status": http_status,
            "identity_verified": identity_verified, "endpoint": ENDPOINT,
            "method": "GET", "requests": 0 if status in {
                "MISSING_CONFIGURATION", "INVALID_ORIGIN", "INVALID_TOKEN_FORMAT"
            } else 1, "remote_writes": 0,
            "utc": dt.datetime.now(dt.timezone.utc).isoformat()}


def probe(host, token, opener=None):
    if not host or not token:
        return result("MISSING_CONFIGURATION")
    try:
        origin = normalize_host(host)
    except ValueError:
        return result("INVALID_ORIGIN")
    if not token.isascii() or not token.strip() or any(c.isspace() for c in token):
        return result("INVALID_TOKEN_FORMAT")
    request = urllib.request.Request(origin + ENDPOINT,
        headers={"Authorization": "Bearer " + token, "Accept": "application/json"},
        method="GET")
    # Disable redirects and environment proxies; verify HTTPS with system CA.
    opener = opener or urllib.request.build_opener(
        urllib.request.ProxyHandler({}), NoRedirect())
    try:
        with opener.open(request, timeout=20) as response:
            code = response.status
            if code != 200:
                return result("HTTP_REJECTED", http_status=code)
            data = response.read(MAX_BYTES + 1)
            if len(data) > MAX_BYTES:
                return result("INVALID_RESPONSE", http_status=code)
            try:
                body = json.loads(data)
            except (ValueError, UnicodeError):
                return result("INVALID_RESPONSE", http_status=code)
            if (not isinstance(body, dict)
                    or not isinstance(body.get("id"), str) or not body["id"]
                    or not isinstance(body.get("userName"), str) or not body["userName"]
                    or body.get("active") is False):
                return result("INVALID_IDENTITY", http_status=code)
            return result("PASS", http_status=200, identity_verified=True)
    except urllib.error.HTTPError as exc:
        status = {401: "UNAUTHORIZED", 403: "FORBIDDEN", 404: "NOT_AVAILABLE",
                  429: "RATE_LIMITED"}.get(exc.code, "HTTP_REJECTED")
        return result(status, http_status=exc.code)
    except (OSError, ValueError):
        return result("NETWORK_OR_TLS_FAILURE")


def main():
    evidence = probe(os.environ.get("DATABRICKS_HOST", ""),
                     os.environ.get("DATABRICKS_TOKEN", ""))
    evidence["scope"] = "workspace_identity_only"
    evidence["commit"] = os.environ.get("GITHUB_SHA", "local")
    evidence["run_id"] = os.environ.get("GITHUB_RUN_ID", "local")
    target = Path(os.environ.get("RUNNER_TEMP", ".")) / "api01-evidence.json"
    target.write_text(json.dumps(evidence, indent=2, sort_keys=True))
    print("DATA_W05_API01=" + json.dumps(evidence, sort_keys=True))
    return 0 if evidence["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
