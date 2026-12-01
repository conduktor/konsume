#!/usr/bin/env bash
# Runs JsonParsersBench (JsonCursor against other JSON parsers, time and allocations) and saves
# JMH's results in bench/results/parsers/<date-time>-<commit>[-dirty].json: apart from the
# results of bench/run.sh, which bench/compare.sh compares.
set -euo pipefail
cd "$(dirname "$0")/.."

commit=$(git rev-parse --short HEAD)
dirty=""
git diff --quiet HEAD -- . ':(exclude)bench/results' || dirty="-dirty"
mkdir -p bench/results/parsers
out="$PWD/bench/results/parsers/$(date +%Y%m%d-%H%M)-$commit$dirty.json"

sbt -batch "bench/Jmh/run -f 2 -wi 3 -i 5 -prof gc -rf json -rff $out konsume.bench.JsonParsersBench"
echo "results: ${out#$PWD/}"
