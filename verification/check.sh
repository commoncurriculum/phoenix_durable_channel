#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
jar="${TLA2TOOLS:-$HOME/.cache/tla2tools-1.7.4.jar}"
if [ ! -f "$jar" ]; then
  mkdir -p "$(dirname "$jar")"
  curl -sSL -o "$jar" https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
  echo "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88  $jar" | sha256sum -c --quiet
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cp "$here"/*.tla "$work/"

tlc() {
  (cd "$work" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto -cleanup "$1.tla" -config "$2" 2>&1)
}

failures=0

check_model() {
  local module="$1"
  echo "$module, the code as it is: every rule holds"
  cp "$here/$module.cfg" "$work/$module-as-is.cfg"
  if ! out="$(tlc "$module" "$module-as-is.cfg")" || ! grep -q "No error has been found" <<<"$out"; then
    echo "$out" | grep -v JAVA_TOOL_OPTIONS
    echo "FAILED: a rule breaks on the code as it is. Read the trace with the /statechart skill."
    exit 1
  fi
  grep "distinct states found" <<<"$out"
  if [ -f "$here/${module}Liveness.cfg" ]; then
    echo "$module, the code as it is: every liveness rule holds"
    cp "$here/${module}Liveness.cfg" "$work/$module-liveness.cfg"
    if ! out="$(tlc "$module" "$module-liveness.cfg")" || ! grep -q "No error has been found" <<<"$out"; then
      echo "$out" | grep -v JAVA_TOOL_OPTIONS
      echo "FAILED: a liveness rule breaks on the code as it is."
      exit 1
    fi
    grep "distinct states found" <<<"$out"
  fi
}

group="${1:-all}"
case "$group" in
  all|other-models|durable-model|durable-invariants|durable-properties) ;;
  *) echo "Unknown verification group: $group" >&2; exit 1 ;;
esac

check() {
  local module="$1" constants="$2" liveness="${3:-$2}"
  if [ "$module" = DurableMessages ]; then
    case "$group" in
      other-models) return 0 ;;
      durable-model) check_model "$module"; return 0 ;;
      all) check_model "$module" ;;
    esac
  else
    if [[ "$group" != all && "$group" != other-models ]]; then return 0; fi
    check_model "$module"
  fi
  while read -r broken rule kind; do
    if [[ "$group" = durable-invariants && "$kind" = PROPERTY ]]; then continue; fi
    if [[ "$group" = durable-properties && "$kind" = INVARIANT ]]; then continue; fi
    echo "  checking $rule with $broken"
    printf 'SPECIFICATION Spec\nCONSTANTS\n%s\n  Broken = "%s"\nCHECK_DEADLOCK FALSE\n%s %s\n' \
      "$([ "$kind" = PROPERTY ] && echo "$liveness" || echo "$constants")" "$broken" "$kind" "$rule" \
      >"$work/$module-$broken-$rule.cfg"
    out="$(tlc "$module" "$module-$broken-$rule.cfg" || true)"
    if grep -qE "Invariant $rule is violated|Temporal properties were violated" <<<"$out"; then
      echo "  breaks as it should: $rule, when $broken"
    else
      echo "  DID NOT BREAK: $rule, when $broken"
      failures=$((failures + 1))
    fi
  done
}

check PhoenixDurableChannel "  MaxFaults = 3
  MaxUserSteps = 2
  MaxPush = 2" <<'EOF'
closeIsFinal ReconnectsUnlessAsked INVARIANT
pushesWaitOnLoss WaitingPushCanBeAnswered INVARIANT
replyAfterTimeout AnsweredOnce INVARIANT
staleJoinReply ClosedOnlyWhenLeft INVARIANT
noJoinRefCheck ClosedOnlyWhenLeft INVARIANT
noLeaveOnJoinTimeout ServerForgetsClosedChannel INVARIANT
joinedIgnoresError JoinedIsReal INVARIANT
noRejoinOnOpen NoChannelWaitsOnAnOpenConnection INVARIANT
noRejoinOnOpen RejoinsWhenItCan PROPERTY
noPushTimer EveryPushAnswered PROPERTY
rebufferOnLoss HandledOnce INVARIANT
flushReversed HandledInOrderOnAJoin INVARIANT
replacedCloses ClosedOnlyWhenLeft INVARIANT
openAfterCallback KnowsWhetherTheSocketIsOpen INVARIANT
leaveOnlyWhenOpen ServerForgetsClosedChannel INVARIANT
EOF

check DurableMessages "  MaxPush = 2
  MaxPublish = 0
  MaxOthers = 0
  Afters = {}
  MaxFaults = 1
  MaxStops = 1
  Reads = \"channel\"" "  MaxPush = 1
  MaxPublish = 1
  MaxOthers = 0
  Afters = {}
  MaxFaults = 1
  MaxStops = 0
  Reads = \"channel\"" <<'EOF'
noReplace HandledOnceUnlessCrashed INVARIANT
noCountRecord AnsweredAsHandled INVARIANT
noResend CatchesUp PROPERTY
renumberHandled HandledOnceUnlessCrashed INVARIANT
keepAnswered AnsweredOnce INVARIANT
earlyTimeout TimeoutOnlyWhenClosed INVARIANT
loseAtSync LostOnlyWhenForgotten INVARIANT
noLoseUnread CatchesUp PROPERTY
staleLast LostOnlyWhenForgotten INVARIANT
noSyncOnSkip CatchesUp PROPERTY
loseUnhandled LostOnlyWhenHandled INVARIANT
retryIsAnswer OnlyTakenAreAnswered INVARIANT
unmatchedIsAnswer OnlyTakenAreAnswered INVARIANT
staleCount HandledOnceUnlessCrashed INVARIANT
syncBeforeReplace HandledOnceUnlessCrashed INVARIANT
EOF

check ChannelRead "  NodeCount = 2
  MaxPublish = 2
  MaxFaults = 2
  Page = 1" <<'EOF'
deliverOnArrival DeliveredOnceInOrder INVARIANT
replyBeforeResend NothingLostButForgotten INVARIANT
noGapCheck NothingLostButForgotten INVARIANT
noFailOnLoss CatchesUp PROPERTY
noEpochCheck NothingLostButForgotten INVARIANT
fromStartOnReturn DeliveredOnceInOrder INVARIANT
replyOnFirstPage CatchesUp PROPERTY
readTimeout CatchesUp PROPERTY
readWhileAway ReadOnlyWhileJoined INVARIANT
deliversOld NothingAtOrBeforeAfter INVARIANT
noEpochOnPush NothingLostButForgotten INVARIANT
EOF

check SocketBuffer "  MaxPush = 3
  MaxFaults = 2
  MaxUserSteps = 3" <<'EOF'
keepBuffer WrittenOnceInOrder INVARIANT
lateFlush WrittenOnceInOrder INVARIANT
sendWhileConnecting NothingVanishes INVARIANT
noFlush EveryPushGoesOut PROPERTY
EOF

check StreamReader "  MaxAppend = 3
  MaxFaults = 2" <<'EOF'
staleRead InOrder INVARIANT
fromStart InOrder INVARIANT
noSkip InOrder INVARIANT
skipsKept GapsOnlyWhereForgotten INVARIANT
noRetry CatchesUp PROPERTY
noRefresh CatchesUp PROPERTY
EOF

check DurableStreamsNumbering '  Nodes = {"a", "b"}
  Workers = 2
  MaxAppend = 3' <<'EOF'
noStreamSeq NumberedInOrder INVARIANT
givenBeforePost NumberedInOrder INVARIANT
EOF

if [ "$failures" -gt 0 ]; then
  echo "FAILED: $failures rule(s) no longer break on the change they guard against."
  exit 1
fi
echo "OK"
