#!/usr/bin/env bash
# Model-checks all TLA+ specifications and live post-commit traces under verification/tla/ with TLC 1.7.4.
#   *fixed*.cfg must pass (0 errors).
#   Every other .cfg turns one invariant/fix off (or replays an illegal trace) and MUST declare
#   "\* Must fail: <InvariantOrProperty>" on its first line; TLC must fail on that exact rule.
# Usage: bash verification/run_tlc.sh            (needs Java 11+ and network on first run)
set -euo pipefail
cd "$(dirname "$0")/tla"
JAR="${TLA2TOOLS_JAR:-../../.tmp/tla2tools-1.7.4.jar}"
SHA=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
if [ ! -f "$JAR" ]; then
  mkdir -p "$(dirname "$JAR")"
  curl -fsSL -o "$JAR" https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
fi
got=$(sha256sum "$JAR" 2>/dev/null | cut -d' ' -f1 || shasum -a 256 "$JAR" | cut -d' ' -f1)
[ "$got" = "$SHA" ] || { echo "tla2tools.jar checksum $got, expected $SHA (TLC 1.7.4)"; exit 2; }
meta="$(mktemp -d)"
trap 'rm -rf "$meta"' EXIT
status=0
for cfg in *.cfg; do
  name="${cfg%.cfg}"
  if [[ "$name" == object_versions_trace_* ]]; then
    module=ObjectVersionsTrace; base="${name#object_versions_trace_}"
  elif [[ "$name" == manifest_trace_* ]]; then
    module=ManifestTrace; base="${name#manifest_trace_}"
  elif [[ "$name" == manifest_* ]]; then
    module=Manifest; base="${name#manifest_}"
  elif [[ "$name" == levels_trace_* ]]; then
    module=LevelsTrace; base="${name#levels_trace_}"
  elif [[ "$name" == levels_* ]]; then
    module=Levels; base="${name#levels_}"
  elif [[ "$name" == group_commit_trace_* ]]; then
    module=GroupCommitTrace; base="${name#group_commit_trace_}"
  elif [[ "$name" == group_commit_* ]]; then
    module=GroupCommit; base="${name#group_commit_}"
  elif [[ "$name" == cluster_replication_trace_* ]]; then
    module=ClusterReplicationTrace; base="${name#cluster_replication_trace_}"
  elif [[ "$name" == cluster_replication_* ]]; then
    module=ClusterReplication; base="${name#cluster_replication_}"
  elif [[ "$name" == clock_guard_trace_* ]]; then
    module=ClockGuardTrace; base="${name#clock_guard_trace_}"
  elif [[ "$name" == clock_guard_* ]]; then
    module=ClockGuard; base="${name#clock_guard_}"
  elif [[ "$name" == pool_erasure_trace_* ]]; then
    module=PoolErasureTrace; base="${name#pool_erasure_trace_}"
  elif [[ "$name" == pool_erasure_* ]]; then
    module=PoolErasure; base="${name#pool_erasure_}"
  elif [[ "$name" == rebalance_move_trace_* ]]; then
    module=RebalanceMoveTrace; base="${name#rebalance_move_trace_}"
  elif [[ "$name" == rebalance_move_* ]]; then
    module=RebalanceMove; base="${name#rebalance_move_}"
  elif [[ "$name" == resumable_stream_trace_* ]]; then
    module=ResumableStreamTrace; base="${name#resumable_stream_trace_}"
  elif [[ "$name" == resumable_stream_* ]]; then
    module=ResumableStream; base="${name#resumable_stream_}"
  else
    module=ObjectVersions; base="$name"
  fi
  out="$(java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -config "$cfg" -workers 1 -metadir "$meta/$name" "$module.tla" 2>&1 || true)"
  if [[ "$base" == fixed* ]]; then
    if grep -q "No error has been found" <<<"$out"; then
      echo "ok    $name: the rule holds"
    else
      echo "FAIL  $name: expected no error"
      echo "$out" | tail -40
      status=1
    fi
  else
    inv="$(sed -n '1s/.*Must fail: \([A-Za-z0-9_]*\).*/\1/p' "$cfg")"
    if [ -z "$inv" ]; then
      echo "FAIL  $name: negative-control .cfg must declare '\* Must fail: <Invariant>' on line 1"
      status=1
      continue
    fi
    is_prop=0
    if awk '/^[[:space:]]*PROPERTIES([[:space:]]|$)/{p=1} /^[[:space:]]*(INVARIANTS?|CONSTANTS?|SPECIFICATION|INIT|NEXT|SYMMETRY|CONSTRAINT|VIEW|CHECK_DEADLOCK)\b/{if (!/^[[:space:]]*PROPERTIES/) p=0} p' "$cfg" | grep -qw "$inv"; then
      is_prop=1
    fi
    if [ "$is_prop" -eq 1 ]; then
      if grep -q "Temporal properties were violated" <<<"$out"; then
        echo "ok    $name: the check catches the bug this fix prevents ($inv)"
      else
        echo "FAIL  $name: expected temporal property $inv to be violated"
        echo "$out" | tail -40
        status=1
      fi
    elif grep -q "Invariant $inv is violated" <<<"$out"; then
      echo "ok    $name: the check catches the bug this fix prevents ($inv)"
    else
      echo "FAIL  $name: expected $inv to be violated"
      echo "$out" | tail -40
      status=1
    fi
  fi
done
exit $status
