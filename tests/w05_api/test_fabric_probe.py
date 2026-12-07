import json
import urllib.error

import pytest

from industrial_lakehouse.platforms.fabric_probe import URL, probe


class Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, limit):
        return json.dumps({"value": [{"displayName": "private", "id": "private-id",
            "capacityId": "private-capacity"}], "continuationUri": "https://example.invalid"}).encode()


class Opener:
    def open(self, request, timeout):
        assert request.full_url == URL and request.get_method() == "GET"
        assert request.get_header("Authorization") == "Bearer dummy"
        return Response()


def test_pass_no_identity_leak():
    result = probe("dummy", Opener())
    assert result["status"] == "PASS" and result["requests"] == 1
    assert result["page_capacity_assigned_count"] == 1 and result["more_pages"]
    assert "private" not in json.dumps(result)
    assert not result["capacity_eligibility_verified"]


@pytest.mark.parametrize("token", ["", "a b", "a\nb"])
def test_invalid_no_requests(token):
    assert probe(token, Opener())["requests"] == 0


@pytest.mark.parametrize("code", [302, 401, 403, 429])
def test_error_sanitized(code):
    class Fail:
        def open(self, request, timeout):
            raise urllib.error.HTTPError(URL, code, "private message", None, None)
    result = probe("dummy", Fail())
    assert result["status"] == "BLOCKED" and result["http_status"] == code
    assert "private" not in json.dumps(result)
