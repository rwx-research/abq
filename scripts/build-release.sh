#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/build-release.sh <rust-target> <platform>

target="$1"
platform="$2"

rustup target add "$target"
cargo build --locked --release --all-features --target "$target"

release_dir="release/abq_$(cat build_artifact/abq_version.txt)_${platform}"
mkdir -p "$release_dir"
cp "target/$target/release/abq" "target/$target/release/abq_tester_harness" "$release_dir/"
