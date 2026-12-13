#!/usr/bin/env bash
set -euo pipefail

cargo check --locked --all-targets --no-default-features --features production-transport
cargo test --locked --test terminal_lifecycle --no-default-features --features test-transport linux_openpty_restores_kernel_state -- --exact
cargo test --locked --test feature_selection default_is_production_only -- --exact

set +e
output="$(cargo check --locked --all-targets --no-default-features --features production-transport,test-transport 2>&1)"
status=$?
set -e
printf '%s\n' "$output"

if [[ $status -ne 101 ]]; then
  echo "Expected Cargo exit 101 for mutually exclusive features, got $status" >&2
  exit 1
fi

expected="error: features \`test-transport\` and \`production-transport\` are mutually exclusive"
if [[ "$(printf '%s\n' "$output" | awk -v expected="$expected" '$0 == expected { count++ } END { print count + 0 }')" -ne 1 ]]; then
  echo "Expected exactly one dedicated feature-conflict compile_error" >&2
  exit 1
fi

if [[ "$(printf '%s\n' "$output" | awk '/^error(\[[^]]+\])?:/ && $0 !~ /^error: could not compile / { count++ } END { print count + 0 }')" -ne 1 ]]; then
  echo "Mutual-exclusion check failed for an additional compiler error" >&2
  exit 1
fi

cargo test --locked --test api_boundaries --no-default-features --features test-transport combined_production_constructors_are_unnameable -- --exact
cargo test --locked --test api_boundaries --no-default-features --features production-transport combined_production_constructors_are_unnameable -- --exact
cargo test --locked --test app_live_contract --no-default-features --features test-transport reconciliation_target_and_state_persistence -- --exact
