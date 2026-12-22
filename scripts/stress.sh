#!/usr/bin/env bash
# Run all scalable E2E cases with the pinned nats-server on PATH.
set -euo pipefail

cd "$(dirname "$0")/.."
export ANTS_REQUIRE_TOOLS=1
export ANTS_STRESS=${ANTS_STRESS:-2}
if [[ ! $ANTS_STRESS =~ ^[1-9][0-9]*$ ]]; then
    printf 'stress: ANTS_STRESS must be a positive integer\n' >&2
    exit 2
fi

cargo test --locked -p ants-node --test e2e --no-run
status=0
for scenario in flood reloads_under flapping full_hub storm many_ants \
    ants_move_between_machines an_ant_moves_between_leaf task_board; do
    cargo test --locked -p ants-node --test e2e -- "$scenario" || status=1
done
exit "$status"
