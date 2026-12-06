import io
import json
import urllib.error
import urllib.parse

from industrial_lakehouse.platforms.api_discovery import Client, discover

HOST = "https://dbc-example.cloud.databricks.com"
TOKEN = "test-only"


class Response(io.BytesIO):
    status = 200


class Fake:
    def __init__(self, deny=False):
        self.calls = []
        self.deny = deny

    def open(self, request, timeout):
        assert request.get_method() == "GET" and timeout == 10
        url = urllib.parse.urlsplit(request.full_url)
        assert url.netloc == "dbc-example.cloud.databricks.com"
        self.calls.append(url)
        key = url.path.split("/")[-1]
        if key == "catalogs" and self.deny:
            raise urllib.error.HTTPError(request.full_url, 403, TOKEN, {}, None)
        data = {
            "catalogs": {"catalogs": [{"name": "workspace", "owner": "private-email"},
                                      {"name": "private-catalog"}, {"name": "samples"}]},
            "schemas": {"schemas": [{"name": "default"}, {"name": "information_schema"}]},
            "volumes": {"volumes": [{"name": "private-volume", "volume_type": "MANAGED"}]},
            "warehouses": {"warehouses": [{"id": "private-id", "cluster_size": "2X-Small",
                                          "enable_serverless_compute": True, "state": "STOPPED"}]},
            "list": {},
        }[key]
        return Response(json.dumps(data).encode())


def test_discovery_redaction_and_skip_builtins():
    fake = Fake()
    result = discover(Client(HOST, TOKEN, fake))
    assert result["status"] == "PASS" and result["remote_writes"] == 0
    assert result["requests"] == len(fake.calls) == 9
    assert result["checks"]["catalogs"]["count"] == 3
    assert result["catalog_inventory"][0]["schemas"][0]["volume_listing"]["count"] == 1
    assert result["warehouse_inventory"][0]["serverless"]
    for value in ("private-email", "private-catalog", "private-volume", "private-id", TOKEN):
        assert value not in json.dumps(result)


def test_denied_not_reported_empty_success():
    result = discover(Client(HOST, TOKEN, Fake(deny=True)))
    assert result["status"] == "PARTIAL"
    assert result["checks"]["catalogs"]["http_status"] == 403


def test_pagination():
    class Pages:
        def open(self, request, timeout):
            page = "page_token=" in request.full_url
            return Response(json.dumps({"catalogs": [{"name": "b" if page else "a"}],
                **({} if page else {"next_page_token": "opaque"})}).encode())
    rows, report = Client(HOST, TOKEN, Pages()).listing("catalogs")
    assert [r["name"] for r in rows] == ["a", "b"]
    assert report["status"] == "PASS"


def test_page_limit():
    class Pages:
        def __init__(self):
            self.n = 0

        def open(self, request, timeout):
            self.n += 1
            return Response(json.dumps({"catalogs": [], "next_page_token": str(self.n)}).encode())
    _, report = Client(HOST, TOKEN, Pages()).listing("catalogs")
    assert report["status"] == "PAGE_LIMIT"


def test_request_cap():
    fake = Fake()
    client = Client(HOST, TOKEN, fake)
    client.requests = 32
    _, report = client.listing("catalogs")
    assert report["status"] == "REQUEST_LIMIT" and not fake.calls
