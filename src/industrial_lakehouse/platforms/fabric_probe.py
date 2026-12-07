"""FAB-01: one read-only, sanitized Fabric REST authentication probe."""
import json
import os
from pathlib import Path
import urllib.error
import urllib.request

from industrial_lakehouse.platforms.api_probe import NoRedirect

URL = "https://api.fabric.microsoft.com/v1/workspaces"
LIMIT = 2 * 1024 * 1024


def probe(token, opener=None):
    report = {"status": "BLOCKED", "requests": 0, "remote_writes": 0,
              "capacity_eligibility_verified": False, "paid_resources_authorized": False}
    if not token or not token.isascii() or any(c.isspace() for c in token):
        report["reason"] = "TOKEN_NOT_CONFIGURED_OR_INVALID"
        return report
    opener = opener or urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    request = urllib.request.Request(URL, method="GET",
        headers={"Authorization": "Bearer " + token, "Accept": "application/json"})
    report["requests"] = 1
    try:
        with opener.open(request, timeout=20) as response:
            if response.status != 200:
                report["reason"] = "UNEXPECTED_HTTP_STATUS"
                return report
            raw = response.read(LIMIT + 1)
            if len(raw) > LIMIT:
                report["reason"] = "RESPONSE_LIMIT"
                return report
            value = json.loads(raw)
        rows = value["value"]
        if not isinstance(rows, list) or any(not isinstance(r, dict) for r in rows):
            raise ValueError("invalid response")
        report.update(status="PASS", http_status=200, authentication_verified=True,
                      page_workspace_count=len(rows),
                      page_capacity_assigned_count=sum(bool(r.get("capacityId")) for r in rows),
                      more_pages=bool(value.get("continuationToken") or value.get("continuationUri")))
    except urllib.error.HTTPError as exc:
        report.update(reason="HTTP_" + str(exc.code), http_status=exc.code)
    except (OSError, ValueError, TypeError, KeyError):
        report["reason"] = "NETWORK_OR_RESPONSE_ERROR"
    return report


def main():
    report = probe(os.environ.get("FABRIC_ACCESS_TOKEN", ""))
    report["commit"] = os.environ.get("GITHUB_SHA", "local")
    report["github_run_id"] = os.environ.get("GITHUB_RUN_ID", "local")
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "fab01-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_FAB01=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
