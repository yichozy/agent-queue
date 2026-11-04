# agent-queue

A **ConnectRPC**-based streaming token queue with **resumable subscriptions**.

- **Producers** push tokens into a named `channel` (LLM stream output, event streams, logs — arbitrary bytes).
- **Consumers** receive tokens in real time through the server-streaming `Subscribe` RPC.
- Every token has a **monotonically increasing offset within its channel**. After a network hiccup, a proxy timeout or a browser refresh breaks the stream, a consumer reconnects with "last received offset + 1" (or simply a stable `consumer_id` so the server resumes from its ACK), and **no token is lost or duplicated**.
- If the reconnect point has already been removed by retention, the server explicitly sends a `CursorExpired` event with the missing range and continues from the earliest available token instead of silently dropping data.

The ConnectRPC protocol is compatible with **Connect / gRPC / gRPC-Web**, so browsers can consume the stream directly via `connect-web` / `connect-es`.

```
producer ──Publish/PublishBatch──▶ ┌─────────────────────────────┐
                                  │ channel: "run-123"          │
                                  │  offset  payload            │
                                  │   1      "Hel"              │
                                  │   2      "lo,"   retention  │
                                  │   3      " wor"  ──────────▶│──Subscribe(from_offset=3)──▶ consumer
                                  │  ...                        │   (reconnect resumes at 3)
                                  └─────────────────────────────┘
```

## Features

- **Resumable subscriptions**: precise replay from `from_offset`; `consumer_id` + `Ack` enables state-free recovery (after a page refresh only the id needs to survive).
- **Explicit gap semantics**: when the resume point was trimmed by retention, the server returns `SubscribeOpened.truncated=true` plus a `CursorExpired` event (first/last offset and missing count) — tokens are never silently dropped.
- **At-least-once delivery + idempotent producers**: `idempotency_key` prevents duplicate writes when a producer retries after a timeout; consumers may at most re-process the last batch and can deduplicate by `offset`.
- **Retention**: per-channel `max_messages` / TTL, configured explicitly via `CreateChannel`, with automatic channel creation and manual `Trim`.
- **Heartbeats**: idle streams receive `Heartbeat` events so clients and proxies can detect dead connections.
- **Browser friendly**: CORS preflight handling, exposed streaming headers, Connect-Web support — a single TypeScript loop consumes the stream.
- **Observable and operable**: `/healthz`, `/readyz`, structured `slog` logging, graceful shutdown (long-lived streams are canceled first, then the server waits).
- **Single binary**: `go build ./cmd/agent-queue` is enough to run the server; an `aq` CLI ships alongside for debugging and demos.

## Quick start

Requirements: Go 1.26+.

```bash
cd agent-queue
make build            # builds bin/agent-queue and bin/aq
./bin/agent-queue     # listens on :9090 by default
```

In another terminal:

```bash
# Producer: push tokens into the demo channel; the channel is auto-created.
./bin/aq publish --channel demo --text "Hello"
./bin/aq publish --channel demo --text ", world"

# Consumer: start consuming from offset 1.
./bin/aq subscribe --channel demo --from 1
# [1] Hello
# [2] , world
```

### Demo: resuming after a dropped stream

`aq subscribe --drop-after N` simulates a network drop: after N tokens the stream is deliberately closed and reconnected through the normal resume path.

```bash
# 1) Producer keeps publishing.
for i in $(seq 1 20); do ./bin/aq publish --channel demo2 --text "token-$i"; sleep 0.1; done

# 2) Consumer drops the connection every 5 tokens; observe contiguous offsets and no duplicates.
./bin/aq subscribe --channel demo2 --consumer-id demo-consumer --drop-after 5
```

### Demo: continuing after a page refresh

A browser refresh drops the connection. Store a stable `consumer_id` in `localStorage` and the server resumes from that consumer's last acknowledged offset + 1:

1. Consume and process offsets 1..N, then call `Ack(N)`.
2. After the refresh, call `Subscribe({channel, consumerId})` again (without `fromOffset`).
3. The server replies `SubscribeOpened{acked_offset: N, resume_from: N+1}` and delivery continues at N+1.

## Docker / Docker Compose

The image is a multi-stage build producing a single binary (distroless, nonroot, read-only root filesystem). Compose includes a health check that probes `/healthz` through the bundled `aq ping`.

```bash
cp .env.example .env          # optional: adjust host port, retention, CORS, ...
docker compose up -d --build  # build and start, waiting for healthy
docker compose ps             # STATUS shows (healthy)
curl -s http://127.0.0.1:9090/healthz

# Health check: `aq` from the host, or the CLI inside the image.
./bin/aq ping
docker compose exec agent-queue /usr/local/bin/aq ping

# Publish / resumable consume.
./bin/aq publish --channel demo --text hello
./bin/aq subscribe --channel demo --from 1

docker compose down
```

- The container always listens on `:9090`; the host port is controlled by `AGENT_QUEUE_PORT`. All server settings are passed as `AGENT_QUEUE_*` environment variables (see `.env.example` or the configuration table below).
- Cross-origin browser access requires `AGENT_QUEUE_CORS_ORIGINS`; do not combine `*` with credentials in production.
- The store is currently in-memory: `docker compose restart/down` loses channels and ACK state. For durability, swap in a persistent `Store` implementation and mount a volume.
- Shortcuts: `make compose-up` / `make compose-down` / `make compose-logs`.

## API overview

Proto definition: [`proto/agentqueue/v1/queue.proto`](proto/agentqueue/v1/queue.proto); package `agentqueue.v1`, service `QueueService`.

| RPC | Type | Description |
|---|---|---|
| `Publish` | unary | Append one token to a channel (creates the channel with server-default retention when absent) |
| `PublishBatch` | unary | Atomically append a batch of tokens; ideal for already-buffered producers |
| `Subscribe` | server streaming | Subscribe to a channel with `from_offset` / `consumer_id` resumption |
| `Ack` | unary | Record the highest offset a consumer has processed (monotonic) |
| `CreateChannel` | unary | Create a channel with an explicit retention policy |
| `DescribeChannel` | unary | Read earliest/latest/count/config |
| `ListChannels` | unary | List all channels |
| `Trim` | unary | Manually drop tokens with offset `< before_offset` |
| `ClearChannel` | unary | Drop all retained tokens (also clears idempotency keys and ACK state; keeps the channel config and latest offset) |
| `ResetChannel` | unary | Full reset: clears messages/idempotency keys/ACKs, resets offsets to zero, keeps the channel name and retention policy (overridable); the next publish gets offset 1 |

Connect procedure path: `/agentqueue.v1.QueueService/<Method>`, supporting the Connect, gRPC and gRPC-Web protocols.

### Subscribe events

```
SubscribeOpened   // First event: resume_from / earliest / latest / acked / truncated / max_batch / heartbeat interval
CursorExpired     // Sent right after opened when the resume point was trimmed: requested_from / earliest_offset / skipped
                  //   earliest_offset=0 means the channel currently retains no tokens at all (all history was trimmed)
TokenBatch        // A run of consecutive tokens (ascending offsets, contiguous across batches)
Heartbeat         // Idle heartbeat: latest_offset / server_time_unix_ms
```

### Resume semantics

The starting point of a `Subscribe` call is chosen by this precedence:

1. Explicit `from_offset` (inclusive, >= 1): e.g. if offset 42 was the last token received, pass `from_offset=43`.
2. No `from_offset` but a `consumer_id`: start at that consumer's last acknowledged offset + 1 on the server.
3. Neither: start at the channel's **earliest retained** token (for an empty channel, start waiting at `latest_offset+1`).

The `SubscribeOpened.resume_from` returned by the server is the **actual** starting point:

- For a healthy resume, `resume_from` equals the requested point.
- When the resume point is older than `earliest_offset` (trimmed by retention), `truncated=true`, a `CursorExpired` event follows, and `resume_from=earliest_offset`.
- If the entire channel history has been trimmed (`earliest_offset=0`, `latest_offset>0`), `truncated=true` is still set and `CursorExpired{earliest_offset: 0, skipped: ...}` is sent; delivery waits for new tokens starting at `latest_offset+1` instead of pretending the resume was seamless.
- When the resume point is greater than `latest_offset+1` (for example after a server restart where the channel restarted from scratch), `resume_from=latest_offset+1`; clients should trust this field and reset their local cursor.

Offset rules:

- Offsets start at **1**, increase contiguously and are never reused.
- `latest_offset` never moves backwards even after retention trims tokens (the next offset of an empty channel is `latest_offset+1`).
- Resumption never produces duplicate tokens: every offset in `[from_offset, latest]` appears at most once.

### Idempotent publishing

`Publish` / `PublishBatch` accept an `idempotency_key` (unique within a channel). If a producer retries with the same key after a timeout, the server returns the original offset with `duplicate=true` and does not enqueue the token again. `PublishBatch` also deduplicates repeated keys within a batch.

### Retention, trimming and clearing

- Auto-created channels use the server-default policy (`--default-max-messages` / `--default-ttl`).
- `CreateChannel` can set `max_messages` (0 = unlimited) and `ttl_seconds` (0 = no expiry) per channel.
- Appends trim by token count, a background sweeper expires TTL'd tokens, and `Trim` removes tokens manually.
- A consumer that has been offline too long may find its resume point trimmed: it receives `truncated` + `CursorExpired` and can decide whether to skip ahead or reload everything.
- `ClearChannel` drops all retained tokens in one call (useful for reclaiming space): it also clears idempotency keys and consumer ACK state but **keeps the channel configuration and latest offset**, so the next publish continues at `latest_offset+1`; an old `from_offset` resume point is reported as `truncated` + `CursorExpired`. Use `Trim` for partial removal by offset.
- `ResetChannel` performs a **full reset** (for example to start a new run under the same channel name): messages, idempotency keys and ACKs are cleared, the offset counter restarts at zero, and the next publish gets offset 1; the channel name and retention policy are kept (a config can override the policy). Connected subscriber cursors become stale and must re-subscribe after a reset; use `ClearChannel` when offsets should stay continuous.

### Heartbeats and dead connections

When a subscription is idle for longer than `--heartbeat-interval` (default 15s), the server sends a `Heartbeat`. Clients can use it to:

- detect dead connections (reconnect after N missed heartbeat periods);
- display consumer lag (`latest_offset - last_received`).

## Browser / frontend integration (connect-web)

CORS is built in (default `--cors-origins=*`; configure explicit origins in production, and do not use `*` together with credentials).

```ts
import { createClient } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { QueueService } from "./gen/agentqueue/v1/queue_connect";

const transport = createConnectTransport({ baseUrl: "http://localhost:9090" });
const client = createClient(QueueService, transport);

// Keep a stable consumer id in localStorage; the server uses it to resume after a refresh.
let consumerId = localStorage.getItem("aq-consumer-id");
if (!consumerId) {
  consumerId = crypto.randomUUID();
  localStorage.setItem("aq-consumer-id", consumerId);
}

let lastOffset = Number(localStorage.getItem("aq-last-offset") ?? 0);

for await (const event of client.subscribe({ channel: "run-123", consumerId })) {
  if (event.opened) {
    // The server tells you where delivery continues; a truncation arrives as a cursorExpired event.
    lastOffset = Number(event.opened.resumeFrom) - 1;
  } else if (event.cursorExpired) {
    console.warn("tokens were trimmed by retention", event.cursorExpired);
    lastOffset = Number(event.cursorExpired.earliestOffset) - 1;
  } else if (event.batch) {
    for (const token of event.batch.tokens) {
      render(new TextDecoder().decode(token.payload));
      lastOffset = Number(token.offset);
    }
    // ACK only after successful processing; after a refresh the server resumes from here.
    await client.ack({ channel: "run-123", consumerId, offset: BigInt(lastOffset) });
    localStorage.setItem("aq-last-offset", String(lastOffset));
  } else if (event.heartbeat) {
    // Optional: update a lag/delay indicator.
  }
}
```

> If the enclosing function throws or the page unloads, the stream is canceled automatically; re-running the same `subscribe` call resumes consumption.
> To avoid relying on server-side ACK state, also keep `lastOffset` in `sessionStorage`/`localStorage` and pass `fromOffset = lastOffset + 1` when reconnecting.

## Go client integration

### Built-in resumable Subscriber (recommended)

The `client` package provides a consumer wrapper with automatic reconnects, exponential backoff, offset tracking and ACKs:

```go
api := client.NewAPI(client.Dial(http.DefaultClient, "http://localhost:9090"))
sub := client.NewSubscriber(api, client.Config{
    Channel:    "run-123",
    ConsumerID: "worker-1",           // stable id: resume from the ACK after a crash/restart
    OnCursorExpired: func(e *v1.CursorExpired) {
        log.Printf("gap: requested=%d earliest=%d skipped=%d", e.RequestedFrom, e.EarliestOffset, e.Skipped)
    },
})

err := sub.Run(ctx, func(ctx context.Context, tokens []*v1.Token) error {
    for _, token := range tokens {
        fmt.Print(string(token.Payload))
    }
    return nil // returning nil makes the library ACK the highest offset of this batch
})
```

How `Run` behaves: recoverable errors (stream drop, `io.EOF`, `Unavailable`, ...) trigger an exponential-backoff reconnect with `from_offset = last received offset + 1`; `SubscribeOpened` is used to reconcile and reset the local cursor; `SimulateDropAfter` supports disconnect demos. The `client` package unit tests cover these scenarios.

### Using the generated Connect client

```go
cc := v1connect.NewQueueServiceClient(connect.NewClient(
    connecthttp.NewTransport(http.DefaultClient, "http://localhost:9090"),
))
stream, err := cc.Subscribe(ctx, &v1.SubscribeRequest{
    Channel:    "run-123",
    ConsumerId: "worker-1",
    FromOffset: &lastReceived, // the offset processed last time
})
for {
    event, err := stream.Receive()
    if errors.Is(err, io.EOF) { break }
    // Process the event, record the offset, and reconnect with from_offset = offset + 1.
}
```

## CLI (aq)

```bash
aq publish  --addr http://127.0.0.1:9090 --channel c --text "hello"
aq publish  --channel c --idempotency-key run-1:1 --text "retry-safe"
printf 'a\nb\nc\n' | aq publish --channel c          # publish one token per stdin line
aq subscribe --channel c --consumer-id me --from 1    # live consumption with automatic resume
aq subscribe --channel c --consumer-id me --drop-after 5   # disconnect/resume demo
aq ack       --channel c --consumer-id me --offset 42
aq describe  --channel c
aq list
aq create    --channel c --max-messages 5000 --ttl 30m
aq trim      --channel c --before 100
aq clear     --channel c                      # drop all retained tokens (latest offset stays)
aq reset     --channel c                      # full reset: offsets restart at 1 (keeps the current policy)
aq reset     --channel c --max-messages 50000 --ttl 30m   # reset and replace the retention policy
aq ping      --addr http://127.0.0.1:9090   # health check (also used by the container health check)
```

The default is `--addr http://127.0.0.1:9090`.

## curl / other clients

Unary RPCs can be called with Connect JSON directly (bytes fields are base64, uint64 fields are strings):

```bash
# Publish
curl -sS -X POST http://localhost:9090/agentqueue.v1.QueueService/Publish \
  -H 'Content-Type: application/json' \
  -H 'Connect-Protocol-Version: 1' \
  -d '{"channel":"demo","token":{"payload":"aGVsbG8=","idempotencyKey":"demo:1"}}'
# {"offset":"1"}

# Read channel watermarks
curl -sS -X POST http://localhost:9090/agentqueue.v1.QueueService/DescribeChannel \
  -H 'Content-Type: application/json' \
  -d '{"channel":"demo"}'

# Server streaming is easiest with buf curl:
buf curl --protocol connect --schema proto --data '{"channel":"demo","fromOffset":"1"}' \
  http://localhost:9090/agentqueue.v1.QueueService/Subscribe
```

Health check:

```bash
curl -s http://localhost:9090/healthz   # {"status":"ok",...}
```

## Configuration

Every flag has an `AGENT_QUEUE_`-prefixed environment variable (precedence: default < environment variable < flag).

| Flag | Environment variable | Default | Description |
|---|---|---|---|
| `--listen` | `AGENT_QUEUE_LISTEN` | `:9090` | Listen address |
| `--log-level` | `AGENT_QUEUE_LOG_LEVEL` | `info` | debug/info/warn/error |
| `--log-format` | `AGENT_QUEUE_LOG_FORMAT` | `text` | text/json |
| `--heartbeat-interval` | `AGENT_QUEUE_HEARTBEAT_INTERVAL` | `15s` | Idle subscription heartbeat interval |
| `--default-max-messages` | `AGENT_QUEUE_DEFAULT_MAX_MESSAGES` | `10000` | Retention count for auto-created channels (0 = unlimited) |
| `--default-ttl` | `AGENT_QUEUE_DEFAULT_TTL` | `1h` | Token TTL for auto-created channels (0 = no expiry) |
| `--max-payload-bytes` | `AGENT_QUEUE_MAX_PAYLOAD_BYTES` | `65536` | Maximum token payload size |
| `--default-max-batch` | `AGENT_QUEUE_DEFAULT_MAX_BATCH` | `32` | Default tokens per subscription frame |
| `--max-batch` | `AGENT_QUEUE_MAX_BATCH` | `256` | Hard upper bound on tokens per frame |
| `--max-batch-tokens` | `AGENT_QUEUE_MAX_BATCH_TOKENS` | `1000` | Maximum tokens per PublishBatch call |
| `--cors-origins` | `AGENT_QUEUE_CORS_ORIGINS` | `*` | Allowed browser origins (comma-separated; empty disables CORS) |
| `--cors-allow-credentials` | `AGENT_QUEUE_CORS_ALLOW_CREDENTIALS` | `false` | Allow browser credentials (cannot be combined with `*`) |
| `--shutdown-timeout` | `AGENT_QUEUE_SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown timeout |
| `--read-header-timeout` | `AGENT_QUEUE_READ_HEADER_TIMEOUT` | `10s` | HTTP header read timeout |

Examples:

```bash
AGENT_QUEUE_LISTEN=:8080 AGENT_QUEUE_DEFAULT_TTL=30m ./bin/agent-queue
./bin/agent-queue --listen=:8080 --cors-origins=http://localhost:5173 --log-format=json
```

## Development

```bash
make test         # go test ./...
make test-race    # all tests with the race detector
make vet          # go vet
make generate     # regenerate Go code from proto (requires buf; plugins are installed into .tools/bin)
make build        # build bin/agent-queue and bin/aq
make smoke        # build and run the end-to-end smoke test (real binaries, real network, real server)
make docker       # build the container image
make compose-up   # docker compose up -d --build --wait
make compose-down # docker compose down
```

`scripts/smoke.sh` starts the real server and verifies: CLI publish/consume, automatic resume after a forced stream drop (contiguous offsets, no duplicates), ACK-based state-free resume after a simulated page refresh, idempotent publishing, describe/list/trim/clear/reset, the Connect JSON protocol, CORS preflight, health checks and graceful shutdown.

Code generation: `buf` + `protoc-gen-go` + `protoc-gen-connect-go` (versions pinned in the Makefile). Generated code is committed, so a plain build/test does not require `buf`.

Test layers:

- `internal/store`: concurrency unit tests for the in-memory store's offsets, retention, idempotency, ACKs and watch primitive;
- `internal/queue`: handler tests for all QueueService RPCs, including real HTTP streaming resume/truncation/heartbeat;
- `client`: scripted tests for reconnects, offset resumption, ACKs and backoff;
- `internal/integration`: full-stack HTTP tests covering "disconnect -> republish -> resume by offset / by ACK -> no loss, no duplicates", retention truncation, CORS/heartbeats/idempotency, and the built-in Subscriber's automatic reconnect + ACK;
- `scripts/smoke.sh` (`make smoke`): end-to-end smoke test with real binaries and a real network.

## Project layout

```
agent-queue/
├── proto/agentqueue/v1/queue.proto   # single source of truth for the protocol
├── gen/agentqueue/v1/                # generated pb + Connect code (committed)
├── cmd/agent-queue/                  # server entry point
├── cmd/aq/                           # debugging/demo CLI
├── client/                           # Go consumer library with auto-reconnect/resume/ACK
├── internal/
│   ├── store/                        # Store interface + in-memory implementation (replaceable with a persistent store)
│   ├── queue/                        # QueueService handlers (Subscribe resume core)
│   ├── config/                       # flag + env configuration
│   ├── transport/                    # HTTP assembly: CORS / logging / panic recovery / health checks
│   └── integration/                  # full-stack integration tests
├── scripts/smoke.sh                  # end-to-end smoke test with real binaries
├── docker-compose.yml / .env.example # Docker Compose deployment (health check via aq ping)
├── Makefile / Dockerfile / .dockerignore / buf.gen.yaml
└── README.md
```

## Design notes and boundaries

**Why offset-based resumption instead of WebSockets / disconnect buffering?**
Connections are stateful and break; tokens are application data. Tokens are retained per channel on the server (in memory today, a persistent store in the future), so the connection is only a consumption view. On reconnect the client only has to say "I processed up to offset N" and delivery resumes from any position. The offset is the single resumption credential: inherently idempotent, verifiable, and usable across processes and languages.

**Delivery semantics**
- Producer side: with an `idempotency_key`, the same key is not written twice within the retention window.
- Consumer side: at-least-once. The last batch may be re-delivered after a disconnect; consumers can deduplicate by offset. `Ack` is monotonic, so repeated ACKs are safe.

**Current limitations / roadmap**
- Storage is **in-memory and single-node**: a process restart loses channels and ACK state (the `Store` interface is ready for a persistent implementation); no horizontal scaling or primary/replica replication yet.
- No authentication or TLS: intended for trusted networks or sidecar deployments; put auth and TLS in a gateway.
- Slow consumers: relies on TCP/HTTP backpressure (blocking `Send`) and retention as a safety net; unlimited offline buffering is intentionally not supported — channel retention determines how much history can be replayed after a disconnect.
- Possible next steps: WAL/file storage, Redis/object-store backends, combined per-channel TTL + size limits, consumer groups (multiple instances sharing a consumer id), OpenTelemetry metrics.
