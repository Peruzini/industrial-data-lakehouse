import pytest

from industrial_lakehouse.platforms.api_provision import Blocked
from industrial_lakehouse.platforms.api_transfer import (
    MANIFEST, expected_directories, safe_path, sha, transfer,
)


class Fake:
    def __init__(self):
        self.files = {}
        self.dirs = set()
        self.writes = []

    def mkdir(self, path):
        self.dirs.add(path)

    def read(self, name):
        return self.files.get(name)

    def write(self, name, data):
        assert name not in self.files
        self.writes.append(name)
        self.files[name] = data

    def listing(self, relative):
        prefix = relative + "/" if relative else ""
        result = {}
        for item, is_dir in [(x, True) for x in self.dirs] + [(x, False) for x in self.files]:
            tail = item.removeprefix(prefix)
            if item.startswith(prefix) and tail and "/" not in tail:
                result[tail] = is_dir
        return result


def report():
    return dict(files_uploaded=0, files_reused=0, files_verified=0,
                bytes_uploaded=0, bytes_verified=0)


def fixture(tmp_path):
    contents = {"bronze/raw/file.parquet": b"parquet", MANIFEST: b"manifest"}
    for name, data in contents.items():
        p = tmp_path / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    return {name: sha(data) for name, data in contents.items()}


def test_upload_and_replay(tmp_path):
    hashes = fixture(tmp_path)
    fake = Fake()
    first = report()
    transfer(fake, tmp_path, hashes, first)
    assert first["status"] == "PASS" and first["files_verified"] == 2
    assert fake.writes[-1] == MANIFEST
    second = report()
    transfer(fake, tmp_path, hashes, second)
    assert second["files_uploaded"] == 0 and second["files_reused"] == 2


def test_tamper_blocks_before_manifest(tmp_path):
    hashes = fixture(tmp_path)
    fake = Fake()
    fake.files["bronze/raw/file.parquet"] = b"wrong"
    with pytest.raises(Blocked, match="REMOTE_FILE_DIGEST_MISMATCH"):
        transfer(fake, tmp_path, hashes, report())
    assert not fake.writes


def test_unexpected_content(tmp_path):
    hashes = fixture(tmp_path)
    fake = Fake()
    fake.files["unexpected"] = b"x"
    with pytest.raises(Blocked, match="UNEXPECTED_REMOTE_CONTENT"):
        transfer(fake, tmp_path, hashes, report())
    assert not fake.writes


@pytest.mark.parametrize("path", ["../x", "/etc/passwd", "a/../b", "a//b", "a\\b", "a?x", "a/./b"])
def test_path_safety(path):
    with pytest.raises(Blocked):
        safe_path(path)


def test_inventory():
    assert expected_directories({"a/b/c": "x", MANIFEST: "y"}) == {
        "": {"a": True, MANIFEST: False}, "a": {"b": True}, "a/b": {"c": False}}
