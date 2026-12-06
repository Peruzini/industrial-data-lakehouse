#!/usr/bin/env bash
# Pin versions, verify each cached/downloaded artifact; never emit an unverified
# classpath. All diagnostics go to stderr.
set -euo pipefail
dir="${1:?output directory required}"
mkdir -p "$dir"
repositories=(
  "https://repo.maven.apache.org/maven2"
  "https://maven-central.storage-download.googleapis.com/maven2"
  "https://repo1.maven.org/maven2"
)
version=3.3.2
verify() {
  local jar="$1" checksum="$2" expected
  [[ -s "$jar" && -s "$checksum" ]] || return 1
  expected=$(awk 'NR == 1 {print $1}' "$checksum")
  [[ "$expected" =~ ^[0-9a-fA-F]{40}$ ]] || return 1
  printf '%s  %s\n' "$expected" "$jar" | sha1sum -c --status
}
fetch() {
  curl --proto '=https' --proto-redir '=https' --fail --silent --show-error \
    --location --retry 1 --retry-all-errors --retry-max-time 30 \
    --connect-timeout 10 --max-time 90 "$1" -o "$2"
}
for artifact in delta-spark_2.12 delta-storage; do
  name="$artifact-$version.jar"
  if verify "$dir/$name" "$dir/$name.sha1"; then
    echo "Verified local cache: $name" >&2
    continue
  fi
  rm -f "$dir/$name" "$dir/$name.sha1"
  resolved=false
  work=$(mktemp -d "$dir/.fetch-XXXXXX")
  trap 'rm -rf "$work"' EXIT
  for repository in "${repositories[@]}"; do
    url="$repository/io/delta/$artifact/$version/$name"
    echo "Resolving $name from $repository" >&2
    rm -f "$work/$name" "$work/$name.sha1"
    if fetch "$url" "$work/$name" &&
       fetch "$url.sha1" "$work/$name.sha1" &&
       verify "$work/$name" "$work/$name.sha1"; then
      mv "$work/$name" "$dir/$name"
      mv "$work/$name.sha1" "$dir/$name.sha1"
      echo "Verified download: $name from $repository" >&2
      resolved=true
      break
    fi
    echo "Repository unavailable or invalid checksum; trying next: $repository" >&2
  done
  rm -rf "$work"
  trap - EXIT
  if [[ "$resolved" != true ]]; then
    echo "All repositories failed for pinned artifact $name" >&2
    exit 1
  fi
done
printf '%s,%s\n' "$dir/delta-spark_2.12-$version.jar" "$dir/delta-storage-$version.jar"
