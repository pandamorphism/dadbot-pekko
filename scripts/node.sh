#!/usr/bin/env bash
# Run one node of part 2, 3, 4 or 5 as a plain JVM. sbt allows one instance per project, so three `sbt runMain`s can't run
# side by side.
#
#   scripts/node.sh 2 0   # part 2, node-0. Start node-0 first: it is the first seed node and forms the cluster
#   scripts/node.sh 2 1
#   scripts/node.sh 3 0   # parts 3, 4 and 5 also need Postgres: docker compose up -d
#
# The classpath is exported from sbt once and again whenever sources or the build change.
set -euo pipefail

usage="usage: node.sh <part: 2|3|4|5> <node: 0|1|2>"
part=${1:?$usage}
n=${2:?$usage}
case $part in
  2) module=part2-messaging ;;
  3) module=part3-delivery ;;
  4) module=part4-idempotency ;;
  5) module=part5-workflow ;;
  *) echo "$usage" >&2; exit 1 ;;
esac

cd "$(git rev-parse --show-toplevel)"

sbt=$(command -v sbt || command -v sbt.bat)
cp=$module/target/classpath.txt

if [[ ! -f $cp || -n $(find build.sbt common/src $module/src -newer "$cp" -print -quit) ]]; then
  mkdir -p $module/target
  "$sbt" -batch -error "export $module/Runtime/fullClasspath" | tail -n 1 | tr -d '\r' > "$cp"
fi

# shellcheck disable=SC2086 # JAVA_OPTS holds several options, e.g. JAVA_OPTS=-Ddadbot.laugh-wait=30s
exec java ${JAVA_OPTS:-} -cp "$(cat "$cp")" "dadbot.part$part.startNode" "$n"
