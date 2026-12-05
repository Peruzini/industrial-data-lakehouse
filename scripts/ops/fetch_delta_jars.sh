#!/usr/bin/env bash
set -euo pipefail
dir="${1:?output directory required}"
mkdir -p "$dir"
for artifact in delta-spark_2.12 delta-storage; do
  name="$artifact-3.3.2.jar"
  url="https://repo.maven.apache.org/maven2/io/delta/$artifact/3.3.2/$name"
  curl -fsSL --retry 5 --retry-all-errors --connect-timeout 15 --max-time 180 "$url" -o "$dir/$name"
  curl -fsSL --retry 5 --retry-all-errors --connect-timeout 15 --max-time 60 "$url.sha1" -o "$dir/$name.sha1"
  expected=$(awk '{print $1}' "$dir/$name.sha1")
  printf '%s  %s\n' "$expected" "$dir/$name" | sha1sum -c >&2
done
printf '%s,%s\n' "$dir/delta-spark_2.12-3.3.2.jar" "$dir/delta-storage-3.3.2.jar"
