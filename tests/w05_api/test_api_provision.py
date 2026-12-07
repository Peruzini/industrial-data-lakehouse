import base64

import pytest

from industrial_lakehouse.platforms.api_provision import (
    Blocked, ROOT, ensure_object, ensure_uc, provision,
)


class Fake:
    def __init__(self):
        self.objects = {}
        self.uc = {}
        self.writes = 0

    def call(self, method, path, params=None, payload=None, missing=False):
        self.writes += method == "POST"
        if "/unity-catalog/" in path:
            if method == "POST":
                key = payload["catalog_name"] + "."
                if "schema_name" in payload:
                    key += payload["schema_name"] + "."
                self.uc[path + "/" + key + payload["name"]] = payload
                return {}
            return self.uc.get(path)
        if path.endswith("mkdirs"):
            return {}
        if path.endswith("get-status"):
            p = params["path"]
            if p not in self.objects:
                return None
            return {"object_type": "NOTEBOOK" if self.objects[p]["format"] == "SOURCE" else "FILE",
                    "language": "PYTHON"}
        if path.endswith("import"):
            assert payload["overwrite"] is False
            assert payload["path"].startswith(ROOT + "/")
            assert payload["path"] not in self.objects
            self.objects[payload["path"]] = payload
            return {}
        if path.endswith("export"):
            return self.objects[params["path"]]
        raise AssertionError(path)


def report():
    return {"modules_verified": 0, "modules_created": 0, "notebooks": {}}


def test_create_and_replay():
    fake = Fake()
    sources = [("src/industrial_lakehouse/__init__.py", b"hello\n"),
               ("notebooks/databricks/01_managed_smoke.py", b"# Databricks notebook source\n")]
    first = report()
    provision(fake, sources, first)
    assert first["schema"] == first["volume"] == "CREATED_VERIFIED"
    assert first["modules_verified"] == first["modules_created"] == 1
    assert first["notebooks"]["01_managed_smoke"] == "CREATED_VERIFIED"
    second = report()
    provision(fake, sources, second)
    assert second["schema"] == second["volume"] == "EXISTING_VERIFIED"
    assert second["modules_created"] == 0
    assert second["notebooks"]["01_managed_smoke"] == "EXISTING_VERIFIED"


def test_conflict_no_overwrite():
    fake = Fake()
    path = ROOT + "/src/module.py"
    ensure_object(fake, path, b"old", False)
    writes = fake.writes
    with pytest.raises(Blocked, match="CONTENT_MISMATCH"):
        ensure_object(fake, path, b"new", False)
    assert fake.writes == writes
    assert base64.b64decode(fake.objects[path]["content"]) == b"old"


def test_schema_mismatch():
    fake = Fake()
    with pytest.raises(Blocked, match="UC_METADATA_MISMATCH"):
        ensure_uc(fake, "schemas", "workspace.industrial_dev",
                  {"catalog_name": "workspace", "name": "industrial_dev"},
                  {"name": "wrong"})


def test_notebook_export_newline_normalization():
    fake = Fake()
    path = ROOT + "/notebooks/test"
    ensure_object(fake, path, b"# Databricks notebook source\n", True)
    assert ensure_object(fake, path, b"# Databricks notebook source\n\n", True) == "EXISTING_VERIFIED"
