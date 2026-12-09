#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/sign-darwin-release.sh <release-dir>

release_dir="$1"

credentials="$(mktemp -d)"
trap 'rm -rf "$credentials"' EXIT
printf '%s\n' "$RWX_APPLE_DEVELOPER_ID_APPLICATION_CERT" > "$credentials/cert.pem"
printf '%s\n' "$RWX_APPLE_APP_STORE_CONNECT_API_KEY" > "$credentials/api-key.json"

# first we sign the binaries. This happens locally.
# Notarization rejects the archive if any binary is unsigned.
for binary in abq abq_tester_harness; do
  rcodesign sign --pem-source "$credentials/cert.pem" --code-signature-flags runtime "$release_dir/$binary"
done

archive="$credentials/abq.zip"
(cd "$(dirname "$release_dir")" && zip -r "$archive" "$(basename "$release_dir")")
rcodesign notary-submit --wait --api-key-path "$credentials/api-key.json" "$archive"
