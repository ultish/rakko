#!/usr/bin/env bash
# Drives the "Use schema" API: schema-choices eligibility and /complete?schema= on a topic with no messages of that type.
# Usage: drive-schema-choice.sh [port]   Exits non-zero on any mismatch.
set -euo pipefail
PORT="${1:-18090}"; B="http://127.0.0.1:$PORT/api"; J='content-type: application/json'
EV="${YAGURA_EVIDENCE:-./evidence-rakko}"; mkdir -p "$EV"
T="verify-pick-$$"; N="verify-named-$$"; NS="it.verify$$"; SUBJ="$NS.Ghost"
trap 'curl -s -XDELETE "$B/p/local/topics/$T?confirm=$T" >/dev/null; curl -s -XDELETE "$B/p/local/topics/$N?confirm=$N" >/dev/null; for s in $SUBJ $N-value; do curl -s -XDELETE "$B/p/local/schemas/$s?confirm=$s&permanent=true" >/dev/null; done' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
curl -sf -XPOST -H "$J" -d "{\"name\":\"$T\",\"partitions\":1,\"replication_factor\":1}" "$B/p/local/topics" >/dev/null
curl -sf -XPOST -H "$J" -d "{\"name\":\"$N\",\"partitions\":1,\"replication_factor\":1}" "$B/p/local/topics" >/dev/null
SCHEMA="{\"type\":\"record\",\"name\":\"Ghost\",\"namespace\":\"$NS\",\"fields\":[{\"name\":\"ghost_field\",\"type\":\"string\"}]}"
curl -sf -XPOST -H "$J" -d "$(jq -n --arg s "$SCHEMA" '{schema:$s}')" "$B/p/local/schemas/$SUBJ" >/dev/null
curl -sf -XPOST -H "$J" -d '{"schema":"\"string\""}' "$B/p/local/schemas/$N-value" >/dev/null
curl -sf "$B/p/local/topics/$T/schema-choices" | tee "$EV/schema-choices.json" \
  | jq -e --arg s "$SUBJ" '.eligible == true and (.subjects | index($s) != null) and all(.subjects[]; (endswith("-key") or endswith("-value")) | not)' >/dev/null || fail "schema-choices"
curl -sf -XPOST -H "$J" -d '{"input":"value."}' "$B/p/local/topics/$T/complete?schema=$SUBJ" | tee "$EV/complete-chosen.json" \
  | jq -e '.candidates == ["ghost_field"]' >/dev/null || fail "chosen schema completion"
curl -sf "$B/p/local/topics/$N/schema-choices" | jq -e '.eligible == false and .subjects == []' >/dev/null || fail "topic-name strategy must be ineligible"
[ "$(curl -s -o /dev/null -w '%{http_code}' -XPOST -H "$J" -d '{"input":"value."}' "$B/p/local/topics/$T/complete?schema=no.Such.$$")" = 404 ] || fail "unknown subject"
echo "ok"
