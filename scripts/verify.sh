#!/bin/sh
set -eu

cd "$(dirname -- "$0")/.."
target=${CARGO_TARGET_DIR:-target}
case "$target" in
    /*) ;;
    *) target="$(pwd)/$target" ;;
esac
export CARGO_TARGET_DIR="$target"

rustc --version
cargo --version
cargo test --locked --offline --all-targets
cargo build --locked --offline --bin fencegrain
sh scripts/blackbox.sh "$target/debug/fencegrain"
sh scripts/expiry_blackbox.sh "$target/debug/fencegrain"
