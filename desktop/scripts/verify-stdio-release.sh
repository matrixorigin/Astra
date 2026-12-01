#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
release_dir="$(mktemp -d)"
trap 'rm -rf -- "$release_dir"' EXIT
archive=astra-v0.2.4-linux-amd64.tar.gz
digest=6e06c98a2f6ec8a05bddac1eaf240d914339bda018ef308f353aa30d39bc0a34
curl --fail --show-error --silent --location --retry 2 \
  "https://github.com/matrixorigin/Astra/releases/download/v0.2.4/$archive" \
  --output "$release_dir/$archive"
printf '%s  %s\n' "$digest" "$release_dir/$archive" | sha256sum --check
tar -xzf "$release_dir/$archive" -C "$release_dir" astra
node "$script_dir/verify-stdio.mjs" "$release_dir/astra"
