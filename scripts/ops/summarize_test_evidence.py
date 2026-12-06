"""Aggregate all isolated JUnit files and reject skipped/incomplete coverage."""
import json
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


def main():
    root = Path(sys.argv[1])
    files = (root / "test-files.txt").read_text().splitlines()
    names = [p.removeprefix("tests/").replace("/", "__").removesuffix(".py")
             for p in files]
    if not names or len(set(names)) != len(names):
        raise ValueError("invalid test file inventory")
    counts = dict(tests=0, failures=0, errors=0, skipped=0)
    for name in names:
        report = root / (name + ".xml")
        suites = ET.parse(report).getroot()
        nodes = [suites] if suites.tag == "testsuite" else list(suites.findall("testsuite"))
        if not nodes or sum(int(node.attrib["tests"]) for node in nodes) == 0:
            raise ValueError("empty test report: " + name)
        for node in nodes:
            for key in counts:
                counts[key] += int(node.attrib[key])
    counts["passed"] = counts["tests"] - sum(counts[k] for k in (
        "failures", "errors", "skipped"))
    counts["files"] = len(names)
    (root / "summary.json").write_text(json.dumps(counts, indent=2) + "\n")
    print("Q03_TEST_SUMMARY=" + json.dumps(counts, sort_keys=True))
    if counts["passed"] != counts["tests"]:
        raise SystemExit("incomplete suite pass")


if __name__ == "__main__":
    main()
