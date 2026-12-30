#!/usr/bin/env bash
# Table C1 step 5: Jobs 1-3 (clean/dedupe/validate -> encode -> causal window features -> join).
set -euo pipefail
source "$(dirname "$0")/env.sh"
$HFDS features --dataset "$DATASET"
