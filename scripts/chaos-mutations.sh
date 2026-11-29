#!/usr/bin/env bash
# Checks that the chaos harness catches known bugs in the real system.
#
# Each mutation injects one known bug into raft-core, the server or the
# key-value state machine, builds the real binary, and runs `raft-kv chaos`
# several times against it. It reports how many runs detected the bug.
# Source files are restored afterwards, also on failure or Ctrl-C.
#
# Usage: scripts/chaos-mutations.sh [runs] [seconds]   (default: 5 runs of 20 s)

set -euo pipefail

RUNS="${1:-5}"
SECONDS_PER_RUN="${2:-20}"
RAFT="crates/raft-core/src/raft.rs"
NODE="crates/server/src/node.rs"
KV="crates/kv/src/store.rs"
FILES=("$RAFT" "$NODE" "$KV")
cd "$(git rev-parse --show-toplevel)"

if ! git diff --quiet -- "${FILES[@]}"; then
  echo "error: mutated files have uncommitted changes; commit or stash them first" >&2
  exit 1
fi
trap 'git checkout -q -- "${FILES[@]}"; cargo build -q --release -p cli 2>/dev/null || true' EXIT

mutate() {
  local file="$1" name="$2" from="$3" to="$4"
  FROM="$from" TO="$to" python3 - "$file" <<'EOF'
import os, sys
path = sys.argv[1]
text = open(path).read()
old, new = os.environ["FROM"], os.environ["TO"]
if old not in text:
    sys.exit(f"pattern not found in {path}: {old}")
open(path, "w").write(text.replace(old, new, 1))
EOF
  if ! cargo build -q --release -p cli 2>/dev/null; then
    echo "error: build failed for mutation: $name" >&2
    exit 1
  fi
  local output failed kind
  output="$(target/release/raft-kv chaos --runs "$RUNS" --duration "$SECONDS_PER_RUN" 2>&1 || true)"
  failed="$(grep -c ': FAILED' <<<"$output" || true)"
  kind="$(grep -m1 -o 'FAILED: [a-z ]*' <<<"$output" | sed 's/FAILED: //' || true)"
  printf '%-45s %-14s %s\n' "$name" "$failed of $RUNS" "${kind:--}"
  git checkout -q -- "$file"
}

printf '%-45s %-14s %s\n' "mutation" "runs caught" "first failure"
mutate "$RAFT" "leader serves reads without confirming" \
  'let (Some(index), true) = (read.index, read.round <= self.confirmed_round) else {' \
  'let (Some(index), true) = (read.index, true) else {'
mutate "$NODE" "followers serve reads from local state" \
  'Err(ReadIndexError::NotLeader { leader_hint }) => {
                        let _ = reply.send(Err(ApiError::NotLeader(self.hint(leader_hint))));' \
  'Err(ReadIndexError::NotLeader { .. }) => {
                        let _ = reply.send(Ok(self.kv.get(&key).map(<[u8]>::to_vec)));'
mutate "$KV" "apply a retried request again" \
  'if sequence == session.sequence {' 'if false && sequence == session.sequence {'
