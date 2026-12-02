#!/usr/bin/env bash

# Publishes the @xkafka/librdkafka packages in a directory, each one only where npm does not have its
# version yet. Every platform package goes first, so the umbrella package never names one that is missing.
#
# usage: publish-npm-librdkafka.sh directory

set -euo pipefail

directory="$1"
expected_platforms=6
visibility_checks="${XKAFKA_NPM_VISIBILITY_CHECKS:-30}"
visibility_interval="${XKAFKA_NPM_VISIBILITY_INTERVAL:-10}"

field() {
  node -p 'require(require("path").resolve(process.argv[1], "package.json"))[process.argv[2]]' "$1" "$2"
}

published() {
  npm view "$1@$2" version >/dev/null 2>&1
}

# npm can take a while to show a version it accepted, and refuses to publish that version again meanwhile ("Cannot
# publish over previously staged version"). So a publish counts as done once npm shows its version, and a failed one
# counts as done if npm comes to show it.
visible() {
  local name="$1" version="$2" _
  for _ in $(seq 1 "$visibility_checks"); do
    if published "$name" "$version"; then return 0; fi
    sleep "$visibility_interval"
  done
  return 1
}

publish() {
  local package="$1"
  local name version
  name="$(field "$package" name)"
  version="$(field "$package" version)"
  if published "$name" "$version"; then
    echo "$name@$version is already published"
    return
  fi
  # The versions name a librdkafka release and a shim build, which npm reads as prereleases, so the tag is given explicitly.
  if (cd "$package" && npm publish --access public --tag latest); then
    visible "$name" "$version" || { echo "npm accepted $name@$version but does not show it" >&2; exit 1; }
  elif visible "$name" "$version"; then
    echo "$name@$version was published, although npm reported a failure"
  else
    echo "could not publish $name@$version" >&2
    exit 1
  fi
}

platforms=("$directory"/librdkafka-*/)
if [[ "${#platforms[@]}" -ne "$expected_platforms" ]]; then
  echo "expected $expected_platforms platform packages in $directory, found ${#platforms[@]}" >&2
  exit 1
fi

for package in "${platforms[@]}"; do
  publish "${package%/}"
done
publish "$directory/librdkafka"
