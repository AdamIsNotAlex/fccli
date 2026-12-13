#!/usr/bin/env bash
set -euo pipefail

export CARGO_NET_OFFLINE=true
if [[ "$RUNNER_OS" != Linux ]]; then
  exec "$@"
fi

exec sudo env \
  "PATH=$PATH" \
  "RUSTUP_HOME=${RUSTUP_HOME:-$HOME/.rustup}" \
  "CARGO_HOME=${CARGO_HOME:-$HOME/.cargo}" \
  CARGO_NET_OFFLINE=true \
  unshare --net bash -ec 'ip link set lo up; exec "$@"' -- "$@"
