#!/bin/sh
set -eu
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked
if command -v uv >/dev/null; then
  uv run --no-project --with 'jsonschema[format]==4.26.0' python tests/integration.py
else
  python3 tests/integration.py
fi
