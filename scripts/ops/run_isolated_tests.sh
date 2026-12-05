#!/usr/bin/env bash
# One fresh Python interpreter and Spark JVM per test file. Never reuse a
# gateway across unrelated suites. Fail closed on missing/partial evidence.
set -euo pipefail
out="${1:?JUnit output directory required}"
mkdir -p "$out"
mapfile -d '' -t tests < <(find tests -type f \( -name 'test_*.py' -o -name '*_test.py' \) -print0 | sort -z)
if (( ${#tests[@]} == 0 )); then
  echo "No tests discovered" >&2
  exit 1
fi
printf '%s\n' "${tests[@]}" > "$out/test-files.txt"
echo "Executing ${#tests[@]} files in isolated processes"
free -h
for file in "${tests[@]}"; do
  name="${file#tests/}"
  name="${name//\//__}"
  name="${name%.py}"
  echo "::group::Isolated test: $file"
  # End-to-end Q03 executes the entire pipeline once; other files retain all
  # their tests. Per-file timeout prevents another silent hour-long hang.
  limit=8m
  if [[ "$file" == tests/end_to_end/* ]]; then limit=18m; fi
  set +e
  timeout --signal=TERM --kill-after=30s "$limit" python -m pytest -v -s "$file" \
    --junitxml="$out/$name.xml"
  rc=$?
  set -e
  echo "::endgroup::"
  if (( rc != 0 )); then
    echo "::error file=$file::Isolated pytest process failed or timed out (exit $rc)"
    exit "$rc"
  fi
done
python scripts/ops/summarize_test_evidence.py "$out"
for evidence in Q01_EVIDENCE Q02_EVIDENCE Q03_EVIDENCE; do
  if [[ ! -s "${!evidence}" ]]; then
    echo "::error::Missing integrated evidence: $evidence"
    exit 1
  fi
done
