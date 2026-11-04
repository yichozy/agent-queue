#!/usr/bin/env bash
#
# End-to-end smoke test for agent-queue.
#
# Starts the real server, publishes tokens through the CLI, proves resumable
# consumption (forced stream drop + auto reconnect, and ACK-based resume after
# a simulated page refresh), exercises admin RPCs, Connect's JSON protocol,
# CORS preflight, health probes and graceful shutdown.
#
# Usage: ./scripts/smoke.sh          (builds are expected in ./bin)
# Requires: curl, awk, grep.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT/bin}"
ADDR="${ADDR:-127.0.0.1:19090}"
BASE="http://$ADDR"
CHANNEL="${CHANNEL:-smoke-$(date +%s)-$$}"
WORK="$(mktemp -d)"
SERVER_LOG="$WORK/server.log"

SERVER_PID=""
SUB_PID=""

cleanup() {
	if [ -n "${SUB_PID:-}" ]; then
		kill -INT "$SUB_PID" 2>/dev/null || true
		wait "$SUB_PID" 2>/dev/null || true
	fi
	if [ -n "${SERVER_PID:-}" ]; then
		kill -INT "$SERVER_PID" 2>/dev/null || true
		wait "$SERVER_PID" 2>/dev/null || true
	fi
	rm -rf "$WORK"
}
trap cleanup EXIT

fail() {
	echo "SMOKE FAIL: $*" >&2
	echo "--- server log ---" >&2
	cat "$SERVER_LOG" >&2 || true
	exit 1
}

publish() {
	"$BIN/aq" publish --addr "$BASE" --channel "$CHANNEL" "$@"
}

# wait_until <description> <command...>: poll a command until it succeeds.
wait_until() {
	local description="$1"
	shift
	local attempt
	for attempt in $(seq 1 200); do
		if "$@" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.05
	done
	return 1
}

assert_offsets() {
	local file="$1" want="$2"
	local got
	got="$(grep -o '^\[[0-9]*\]' "$file" | tr -d '[]' | paste -sd ' ' -)"
	if [ "$got" != "$want" ]; then
		fail "tokens in $file are [$(echo "$got")], want [$want]"
	fi
}

echo "== 0. preflight checks"
[ -x "$BIN/agent-queue" ] || fail "missing $BIN/agent-queue (run: make build)"
[ -x "$BIN/aq" ] || fail "missing $BIN/aq (run: make build)"

echo "== 1. start server (channel: $CHANNEL)"
"$BIN/agent-queue" --listen "$ADDR" --heartbeat-interval 1s --log-level info >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!
wait_until "health endpoint" curl -sf "$BASE/healthz" || fail "server did not become healthy"
curl -sf "$BASE/readyz" >/dev/null || fail "readyz not healthy"

echo "== 2. publish 10 tokens through the CLI"
for i in $(seq 1 10); do
	publish --text "tok-$i" >/dev/null || fail "publish tok-$i"
done

echo "== 3. consume with a forced drop after 3 tokens (auto reconnect, no gaps/dupes)"
"$BIN/aq" subscribe --addr "$BASE" --channel "$CHANNEL" \
	--consumer-id smoke-consumer --from 1 --drop-after 3 \
	>"$WORK/sub1.out" 2>"$WORK/sub1.err" &
SUB_PID=$!
wait_until "tokens 1..10" grep -q '^\[10\] tok-10$' "$WORK/sub1.out" || fail "subscriber did not receive token 10"
sleep 0.5
kill -INT "$SUB_PID" 2>/dev/null || true
wait "$SUB_PID" 2>/dev/null || true
SUB_PID=""
assert_offsets "$WORK/sub1.out" "1 2 3 4 5 6 7 8 9 10"
grep -q 'reconnecting:' "$WORK/sub1.err" || fail "expected a reconnect after the forced drop"
[ "$(grep -c '^\[10\] tok-10$' "$WORK/sub1.out")" = "1" ] || fail "token 10 delivered more than once"

echo "== 4. ACK the consumer and verify idempotent publish"
"$BIN/aq" ack --addr "$BASE" --channel "$CHANNEL" --consumer-id smoke-consumer --offset 10 \
	| grep -q 'acked_offset: 10' || fail "ack was not recorded"
first="$(publish --text dup-original --idempotency-key smoke-key)"
retry="$(publish --text dup-retry --idempotency-key smoke-key)"
echo "$first" | grep -q '^offset: ' || fail "first idempotent publish failed"
echo "$retry" | grep -q 'duplicate: true' || fail "retry with the same idempotency key was not deduplicated"
first_offset="$(echo "$first" | awk '/^offset:/ {print $2}')"
retry_offset="$(echo "$retry" | awk '/^offset:/ {print $2}')"
[ "$first_offset" = "$retry_offset" ] || fail "duplicate publish returned a new offset ($retry_offset != $first_offset)"

echo "== 5. simulate a page refresh: same consumer id, no from_offset"
"$BIN/aq" subscribe --addr "$BASE" --channel "$CHANNEL" --consumer-id smoke-consumer \
	>"$WORK/sub2.out" 2>"$WORK/sub2.err" &
SUB_PID=$!
wait_until "opened event" grep -q 'opened:' "$WORK/sub2.err" || fail "second subscriber did not open"
opened_line="$(grep 'opened:' "$WORK/sub2.err" | tail -1)"
echo "$opened_line" | grep -q 'resume_from=11' \
	|| fail "server-side resume did not start at 11: $opened_line"
echo "$opened_line" | grep -q 'acked_offset=10' \
	|| fail "server-side resume did not use ack state: $opened_line"
publish --text "tok-12" >/dev/null || fail "publish tok-12"
publish --text "tok-13" >/dev/null || fail "publish tok-13"
wait_until "token 13" grep -q '^\[13\] tok-13$' "$WORK/sub2.out" || fail "resumed subscriber missed tok-13"
sleep 0.3
kill -INT "$SUB_PID" 2>/dev/null || true
wait "$SUB_PID" 2>/dev/null || true
SUB_PID=""
assert_offsets "$WORK/sub2.out" "11 12 13"

echo "== 6. admin RPCs"
"$BIN/aq" describe --addr "$BASE" --channel "$CHANNEL" >"$WORK/describe.out" \
	|| fail "describe failed"
grep -q 'latest_offset: 13' "$WORK/describe.out" || fail "describe latest_offset != 13: $(cat "$WORK/describe.out")"
grep -q 'count: 13' "$WORK/describe.out" || fail "describe count != 13"
"$BIN/aq" list --addr "$BASE" | grep -q "$CHANNEL" || fail "list did not include the channel"
"$BIN/aq" trim --addr "$BASE" --channel "$CHANNEL" --before 13 >"$WORK/trim.out" \
	|| fail "trim failed"
grep -q 'earliest_offset: 13' "$WORK/trim.out" || fail "trim earliest_offset != 13"
grep -q 'trimmed: 12' "$WORK/trim.out" || fail "trim trimmed != 12"
"$BIN/aq" describe --addr "$BASE" --channel "$CHANNEL" | grep -q 'earliest_offset: 13' \
	|| fail "describe did not reflect trim"

echo "== 7. Connect JSON protocol + CORS via curl"
response="$(curl -sS -X POST "$BASE/agentqueue.v1.QueueService/Publish" \
	-H 'Content-Type: application/json' \
	-H 'Connect-Protocol-Version: 1' \
	-d "{\"channel\":\"$CHANNEL\",\"token\":{\"payload\":\"aGVsbG8=\"}}")"
echo "$response" | grep -q '"offset":"14"' || fail "Connect JSON publish response: $response"
preflight_status="$(curl -sS -o /dev/null -w '%{http_code}' -X OPTIONS \
	"$BASE/agentqueue.v1.QueueService/Subscribe" \
	-H 'Origin: http://localhost:5173' \
	-H 'Access-Control-Request-Method: POST' \
	-H 'Access-Control-Request-Headers: content-type')"
[ "$preflight_status" = "204" ] || fail "CORS preflight status = $preflight_status, want 204"

echo "== 8. clear channel (drops retained tokens, keeps latest offset)"
clear_out="$("$BIN/aq" clear --addr "$BASE" --channel "$CHANNEL")" || fail "clear failed"
echo "$clear_out" | grep -q '^cleared: 2$' || fail "clear cleared != 2: $clear_out"
echo "$clear_out" | grep -q '^earliest_offset: 0$' || fail "clear earliest_offset != 0: $clear_out"
echo "$clear_out" | grep -q '^latest_offset: 14$' || fail "clear latest_offset != 14: $clear_out"
"$BIN/aq" describe --addr "$BASE" --channel "$CHANNEL" | grep -q 'count: 0' || fail "channel not empty after clear"
publish --text "tok-15" | grep -q '^offset: 15$' || fail "publish after clear did not continue at offset 15"

echo "== 9. reset channel (offsets restart at 1)"
reset_out="$("$BIN/aq" reset --addr "$BASE" --channel "$CHANNEL")" || fail "reset failed"
echo "$reset_out" | grep -q '^latest_offset: 0$' || fail "reset latest_offset != 0: $reset_out"
echo "$reset_out" | grep -q '^count: 0$' || fail "reset count != 0: $reset_out"
publish --text "fresh-start" | grep -q '^offset: 1$' || fail "publish after reset did not restart at offset 1"
"$BIN/aq" describe --addr "$BASE" --channel "$CHANNEL" | grep -q 'latest_offset: 1' || fail "describe after reset latest != 1"

echo "== 10. graceful shutdown"
kill -INT "$SERVER_PID" 2>/dev/null || true
wait "$SERVER_PID" 2>/dev/null || true
SERVER_PID=""
grep -q 'agent-queue stopped' "$SERVER_LOG" || fail "missing graceful shutdown log"
if curl -sf --max-time 1 "$BASE/healthz" >/dev/null 2>&1; then
	fail "server still serving after shutdown"
fi

echo "SMOKE OK: channel $CHANNEL exercised resume, idempotency, admin, CORS and shutdown"
