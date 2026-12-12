#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
release_dir="$(mktemp -d)"
trap 'rm -rf -- "$release_dir"' EXIT
version=0.2.15
archive=linux-amd64.tar.gz
digest=a9d93d77388ac3b26add80ea6b7a2f9a64cd3b23d8c93d76127377097f3a47c7
curl --fail --show-error --silent --location --retry 2 --connect-timeout 15 --max-time 150 \
  "https://astra-suite.oss-cn-hangzhou.aliyuncs.com/components/astra/$version/$archive" \
  --output "$release_dir/$archive"
printf '%s  %s\n' "$digest" "$release_dir/$archive" | sha256sum --check
tar -xzf "$release_dir/$archive" -C "$release_dir" astra
test "$("$release_dir/astra" --version)" = "astra $version"
node "$script_dir/verify-stdio.mjs" "$release_dir/astra"
