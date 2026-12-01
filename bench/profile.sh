#!/usr/bin/env bash
# Profiles one case of ShapesBench, or of JsonParsersBench, with JFR: where the CPU time goes,
# what allocates. The recording stays in bench/target (not committed).
#
#   bench/profile.sh <program> <format> [engine]     e.g. bench/profile.sh projectObj Avro
#   bench/profile.sh parsers <variant> <size>        e.g. bench/profile.sh parsers jsonCursor large
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p bench/target
if [ "$1" = "parsers" ]; then
  variant=$2; size=$3
  jfr="$PWD/bench/target/profile-parsers-$variant-$size.jfr"
  rm -f "$jfr"
  sbt -batch "bench/Jmh/run -f 1 -wi 3 -i 5 -p size=$size -jvmArgsAppend \"--add-modules jdk.incubator.vector -XX:StartFlightRecording=filename=$jfr,settings=profile\" konsume.bench.JsonParsersBench.$variant\$" >/dev/null
else
  program=$1; format=$2; engine=${3:-Planned}
  jfr="$PWD/bench/target/profile-$program-$format-$engine.jfr"
  rm -f "$jfr"
  sbt -batch "bench/Jmh/run -f 1 -wi 3 -i 5 -p program=$program -p format=$format -p engine=$engine -jvmArgsAppend -XX:StartFlightRecording=filename=$jfr,settings=profile konsume.bench.ShapesBench" >/dev/null
fi
sbt -batch "bench/runMain konsume.bench.Profile $jfr"
