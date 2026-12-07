import io
import json
import urllib.error

import pytest

from industrial_lakehouse.platforms.api_probe import (
    ENDPOINT, NoRedirect, normalize_host, probe,
)

HOST = "https://dbc-example.cloud.databricks.com"
TOKEN = "test-placeholder-only"


class Response(io.BytesIO):
    status = 200


class Opener:
    def __init__(self, body=None, error=None):
        self.body = body
        self.error = error
        self.calls = []

    def open(self, request, timeout):
        self.calls.append((request, timeout))
        if self.error:
            raise self.error
        return Response(json.dumps(self.body).encode())


def test_identity_and_sanitization():
    opener = Opener({"id": "private-id", "userName": "private@example.invalid",
                     "active": True, "other": "private-value"})
    out = probe(HOST, TOKEN, opener)
    assert out["status"] == "PASS" and out["identity_verified"]
    assert out["requests"] == 1 and out["remote_writes"] == 0
    request, timeout = opener.calls[0]
    assert request.full_url == HOST + ENDPOINT
    assert request.get_method() == "GET" and timeout == 20
    assert request.get_header("Authorization") == "Bearer " + TOKEN
    assert all(v not in json.dumps(out) for v in
               (TOKEN, HOST, "private-id", "private@example.invalid", "private-value"))


@pytest.mark.parametrize("origin", [
    "http://dbc-example.cloud.databricks.com",
    "https://evil.example",
    "https://dbc-example.cloud.databricks.com.evil.example",
    "https://dbc-example.cloud.databricks.com@evil.example",
    HOST + "/api", HOST + "?q=1", HOST + "#x", HOST + ":443",
])
def test_reject_origin(origin):
    opener = Opener()
    assert probe(origin, TOKEN, opener)["status"] == "INVALID_ORIGIN"
    assert opener.calls == []


@pytest.mark.parametrize("code,status", [(401, "UNAUTHORIZED"), (403, "FORBIDDEN"),
    (404, "NOT_AVAILABLE"), (429, "RATE_LIMITED"), (302, "HTTP_REJECTED"),
    (503, "HTTP_REJECTED")])
def test_http_error_is_sanitized(code, status):
    opener = Opener(error=urllib.error.HTTPError(HOST, code, TOKEN, {}, None))
    out = probe(HOST, TOKEN, opener)
    assert out["status"] == status and out["http_status"] == code
    assert TOKEN not in json.dumps(out) and len(opener.calls) == 1


def test_missing_and_invalid_token():
    opener = Opener()
    assert probe("", TOKEN, opener)["status"] == "MISSING_CONFIGURATION"
    assert probe(HOST, "bad\ntoken", opener)["status"] == "INVALID_TOKEN_FORMAT"
    assert not opener.calls


def test_invalid_identity_and_network():
    assert probe(HOST, TOKEN, Opener({"message": "login"}))["status"] == "INVALID_IDENTITY"
    assert probe(HOST, TOKEN, Opener(error=TimeoutError(TOKEN)))["status"] == "NETWORK_OR_TLS_FAILURE"


def test_no_redirect():
    assert NoRedirect().redirect_request(None, None, 302, "", {}, "https://evil.example") is None
    assert normalize_host(HOST + "/") == HOST
