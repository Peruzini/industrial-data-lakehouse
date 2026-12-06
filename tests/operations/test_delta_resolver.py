"""Offline tests of fallback, cache reuse and fail-closed checksum behavior."""
import os
from pathlib import Path
import subprocess

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/ops/fetch_delta_jars.sh"


def mock_curl(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    curl = bin_dir / "curl"
    curl.write_text("""#!/usr/bin/env python3
import hashlib
import os
from pathlib import Path
import sys
from urllib.parse import urlparse

url = next(arg for arg in sys.argv[1:] if arg.startswith("https://"))
out = Path(sys.argv[sys.argv.index("-o") + 1])
with open(os.environ["MOCK_REQUESTS"], "a") as stream:
    stream.write(url + "\\n")
host = urlparse(url).hostname
mode = os.environ["MOCK_MODE"]
if mode == "offline" or host == "repo.maven.apache.org":
    sys.exit(22)
data = b"synthetic test content, not a real JAR"
if url.endswith(".sha1"):
    data = (("0" * 40) if mode == "corrupt" else hashlib.sha1(data).hexdigest()).encode()
out.write_bytes(data)
""")
    curl.chmod(0o755)
    requests = tmp_path / "requests.log"
    env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ["PATH"],
               MOCK_REQUESTS=str(requests), MOCK_MODE="fallback")
    return env, requests


def resolve(directory, env):
    return subprocess.run(
        ["bash", str(SCRIPT), str(directory)],
        env=env, capture_output=True, text=True, timeout=15, check=False,
    )


def test_fallback_and_verified_cache(tmp_path):
    env, requests = mock_curl(tmp_path)
    directory = tmp_path / "jars"
    first = resolve(directory, env)
    assert first.returncode == 0, first.stderr
    paths = [Path(p) for p in first.stdout.strip().split(",")]
    assert len(paths) == 2 and all(p.is_file() for p in paths)
    log = requests.read_text()
    assert "repo.maven.apache.org" in log
    assert "maven-central.storage-download.googleapis.com" in log
    env["MOCK_MODE"] = "offline"
    cached = resolve(directory, env)
    assert cached.returncode == 0 and cached.stdout == first.stdout
    assert requests.read_text() == log
    paths[0].write_bytes(b"corrupted")
    rejected = resolve(directory, env)
    assert rejected.returncode != 0 and not rejected.stdout
    assert not paths[0].exists()


def test_invalid_checksum_never_publishes_classpath(tmp_path):
    env, requests = mock_curl(tmp_path)
    env["MOCK_MODE"] = "corrupt"
    directory = tmp_path / "jars"
    result = resolve(directory, env)
    assert result.returncode != 0 and not result.stdout
    assert "repo1.maven.org" in requests.read_text()
    assert not list(directory.glob("*.jar"))
