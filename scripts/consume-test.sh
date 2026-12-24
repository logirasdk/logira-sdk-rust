#!/usr/bin/env bash
# Run the Logira Rust SDK consume-test example.
# Set LOGIRA_API_KEY before running.
# Optionally override the endpoint with LOGIRA_ENDPOINT (defaults to http://localhost:3000).

set -euo pipefail

: "${LOGIRA_API_KEY:?LOGIRA_API_KEY must be set, e.g. lgr_sandbox_<64-hex-chars>}"
export LOGIRA_ENDPOINT="${LOGIRA_ENDPOINT:-http://localhost:3000}"

cd "$(dirname "$0")/.."
cargo run --example consume_test
