# agent-queue

基于 **ConnectRPC** 的、支持**断点续传**的 streaming token 队列。

- **生产者**向指定 `channel` 推送 token（LLM 流式输出、事件流、日志等任意字节数据）。
- **消费者**通过 server-streaming `Subscribe` 实时接收 token。
- 每个 token 都有 **channel 内单调递增的 offset**。网络抖动、前端刷新页面、代理超时导致断流后，消费者带着「上次收到的 offset + 1」重连（或只带稳定的 `consumer_id` 让服务端按 ACK 续传），**token 不丢、不重**。
- 如果断线时间太久、续传点已被保留策略（retention）清理，服务端会明确下发 `CursorExpired` 事件并告知缺失区间，然后从最早可用的 token 继续，不会静默丢数据。

ConnectRPC 协议同时兼容 **Connect / gRPC / gRPC-Web**，浏览器端可以用 `connect-web` / `connect-es` 直接消费流。

```
producer ──Publish/PublishBatch──▶ ┌─────────────────────────────┐
                                  │ channel: "run-123"          │
                                  │  offset  payload            │
                                  │   1      "Hel"              │
                                  │   2      "lo,"   retention  │
                                  │   3      " wor"  ──────────▶│──Subscribe(from_offset=3)──▶ consumer
                                  │  ...                        │        (断线重连从 3 继续)
                                  └─────────────────────────────┘
```

## 特性

- **断点续传**：`from_offset` 精确续传；`consumer_id` + `Ack` 支持「无客户端状态」恢复（刷新页面后只需保留一个 id）。
- **显式缺口语义**：续传点被 retention 清理时返回 `SubscribeOpened.truncated=true` + `CursorExpired` 事件（缺失起点/终点/条数），不静默丢 token。
- **At-least-once + 幂等生产**：`idempotency_key` 让生产者超时重试不会重复写入；消费端最多重复处理最后一批，`offset` 去重即可。
- **保留策略**：per-channel `max_messages` / TTL，支持 `CreateChannel` 显式配置、自动建 channel、`Trim` 手动清理。
- **心跳**：空闲时下发 `Heartbeat`，便于客户端和中间代理探测死连接。
- **浏览器友好**：CORS 预检、暴露流式响应头、支持 Connect-Web；一条 TS 代码即可消费。
- **可观测/可运维**：`/healthz`、`/readyz`、结构化 `slog` 日志、优雅停机（先取消长连接再等待）。
- **单二进制**：`go build ./cmd/agent-queue` 即可运行；附带 `aq` CLI 用于调试和演示。

## 快速开始

环境要求：Go 1.26+。

```bash
cd agent-queue
make build            # 生成 bin/agent-queue 与 bin/aq
./bin/agent-queue     # 默认监听 :9090
```

另开终端：

```bash
# 生产者：往 demo channel 推送 token，自动创建 channel
./bin/aq publish --channel demo --text "Hello"
./bin/aq publish --channel demo --text ", world"

# 消费者：从 offset 1 开始消费
./bin/aq subscribe --channel demo --from 1
# [1] Hello
# [2] , world
```

### 演示断点续传

`aq subscribe --drop-after N` 会模拟网络断开：收到 N 个 token 后主动断流，并通过正常的续传路径重连。

```bash
# 1) 生产者持续推送
for i in $(seq 1 20); do ./bin/aq publish --channel demo2 --text "token-$i"; sleep 0.1; done

# 2) 消费者每收到 5 个 token 断一次线，观察 offset 连续、无重复
./bin/aq subscribe --channel demo2 --consumer-id demo-consumer --drop-after 5
```

### 演示「刷新页面后继续接收」

浏览器刷新会丢掉连接。只要把稳定的 `consumer_id` 存在 `localStorage`，重连时服务端会按该 consumer 最后 ACK 的 offset + 1 继续推送：

1. 消费并处理 offset 1..N，处理成功后调用 `Ack(N)`；
2. 刷新后重新 `Subscribe({channel, consumerId})`（不传 `fromOffset`）；
3. 服务端返回 `SubscribeOpened{acked_offset: N, resume_from: N+1}`，从 N+1 继续。

## Docker / Docker Compose

镜像使用多阶段构建产出单二进制（distroless、nonroot、只读根文件系统），compose 内置健康检查（用镜像里的 `aq ping` 探测 `/healthz`）。

```bash
cp .env.example .env          # 可选：调整宿主端口、retention、CORS 等
docker compose up -d --build  # 构建并启动，等待 healthy
docker compose ps             # STATUS 显示 (healthy)
curl -s http://127.0.0.1:9090/healthz

# 健康检查：宿主机 aq，或镜像内 CLI
./bin/aq ping
docker compose exec agent-queue /usr/local/bin/aq ping

# 发布 / 续传订阅
./bin/aq publish --channel demo --text hello
./bin/aq subscribe --channel demo --from 1

docker compose down
```

- 容器固定监听 `:9090`；宿主机端口由 `AGENT_QUEUE_PORT` 控制。所有服务端配置通过 `AGENT_QUEUE_*` 环境变量传入（完整列表见 `.env.example` 或下文配置表）。
- 浏览器跨域访问需设置 `AGENT_QUEUE_CORS_ORIGINS`；生产环境不要使用 `*` + credentials 的组合。
- 当前 Store 为内存实现：`docker compose restart/down` 会丢 channel 与 ACK 状态。需要持久化时替换 `Store` 实现并挂载数据卷即可。
- 快捷命令：`make compose-up` / `make compose-down` / `make compose-logs`。

## 接口一览

proto 定义：[`proto/agentqueue/v1/queue.proto`](proto/agentqueue/v1/queue.proto)，包名 `agentqueue.v1`，服务 `QueueService`。

| RPC | 类型 | 说明 |
|---|---|---|
| `Publish` | unary | 向 channel 追加一个 token（channel 不存在则用服务端默认保留策略创建） |
| `PublishBatch` | unary | 原子追加一批 token，适合已缓冲的生产者 |
| `Subscribe` | server streaming | 订阅 channel，支持 `from_offset` / `consumer_id` 续传 |
| `Ack` | unary | 记录 consumer 已处理到的最高 offset（单调递增） |
| `CreateChannel` | unary | 显式创建 channel 并设置保留策略 |
| `DescribeChannel` | unary | 查询 earliest/latest/count/config |
| `ListChannels` | unary | 列出所有 channel |
| `Trim` | unary | 手动丢弃 offset `< before_offset` 的 token |
| `ClearChannel` | unary | 清空 channel 全部保留 token（同时清空幂等键和 ACK 状态；保留 channel 配置与 latest offset） |
| `ResetChannel` | unary | 完整重置：清空消息/幂等键/ACK，offset 归零，保留 channel 名称与保留策略（可覆盖）；下次发布 offset=1 |

Connect procedure 路径：`/agentqueue.v1.QueueService/<Method>`，同时支持 Connect、gRPC、gRPC-Web 三种协议。

### Subscribe 事件

```
SubscribeOpened   // 第一条事件：resume_from / earliest / latest / acked / truncated / max_batch / heartbeat 间隔
CursorExpired     // 续传点已被清理时紧随其后：requested_from / earliest_offset / skipped
                  //   earliest_offset=0 表示 channel 当前已无任何保留 token（整段历史都被清理）
TokenBatch        // 一批连续 offset 的 token（按 offset 升序，跨 batch 连续）
Heartbeat         // 空闲心跳：latest_offset / server_time_unix_ms
```

### 续传语义

`Subscribe` 的起点按以下优先级决定：

1. 显式 `from_offset`（inclusive，≥ 1）：例如上次收到 offset=42，则传 `from_offset=43`；
2. 未传 `from_offset` 且传了 `consumer_id`：从该 consumer 在服务端记录的最后 ACK offset + 1 开始；
3. 都没有：从 channel 当前**最早保留**的 token 开始（空 channel 则从 `latest_offset+1` 开始等新 token）。

服务端返回的 `SubscribeOpened.resume_from` 是**实际**起点：

- 正常续传时 `resume_from == 请求的起点`；
- 续传点早于 `earliest_offset` 时（retention 已清理）`truncated=true`，随后发 `CursorExpired`，`resume_from=earliest_offset`；
- 如果整个 channel 的历史都已被清理（`earliest_offset=0`、`latest_offset>0`），同样标记 `truncated=true` 并下发 `CursorExpired{earliest_offset: 0, skipped: ...}`，然后从 `latest_offset+1` 开始等新 token，不会假装「无缝续传」；
- 续传点比 `latest_offset+1` 还大时（例如服务端重启后 channel 从头开始），`resume_from=latest_offset+1`，客户端应信任该字段并重置本地游标。

offset 规则：

- channel 内从 **1** 开始、连续递增，永不回退/复用；
- 即使 token 被 retention 清理，`latest_offset` 也不回退（空 channel 的 next offset = `latest_offset+1`）；
- 续传不会产生重复 token：`[from_offset, latest]` 之间每个 offset 最多出现一次。

### 幂等发布

`Publish` / `PublishBatch` 支持 `idempotency_key`（同一 channel 内唯一）。生产者超时重试时带相同 key，服务端返回原 offset 且 `duplicate=true`，不会重复入队。`PublishBatch` 对 batch 内的重复 key 同样去重。

### 保留策略与截断

- channel 自动创建时使用服务端默认策略（`--default-max-messages` / `--default-ttl`）；
- `CreateChannel` 可为单个 channel 指定 `max_messages`（0=不限）和 `ttl_seconds`（0=不过期）；
- 追加时按条数裁剪、后台按 TTL 清理，`Trim` 可手动裁剪；
- 消费者断线过久导致续传点被裁剪：`truncated` + `CursorExpired`，客户端据此决定「跳过并继续」还是「重新拉全量」。
- `ClearChannel` 可一次清空 channel 的全部保留 token（用于回收场景）：同时清空幂等键与 consumer ACK 状态，但**保留 channel 配置和 latest offset**，下一次发布从 `latest_offset+1` 继续；旧的 `from_offset` 续传点会被报告为 `truncated` + `CursorExpired`。只想按 offset 部分清理时用 `Trim`。
- `ResetChannel` 用于**完整重置**（例如同一个 channel 名开新一轮）：清空消息、幂等键与 ACK，并把 offset 计数器归零，下一次发布 offset=1；channel 名称和保留策略保留（可传 config 覆盖）。已连接的订阅者游标会失效，reset 后需要重新订阅；想保持 offset 连续则用 `ClearChannel`。

### 心跳与死连接

订阅空闲超过 `--heartbeat-interval`（默认 15s）时服务端发送 `Heartbeat`。客户端可用它：

- 判断连接是否还活着（超过 N 个心跳周期没数据可主动重连）；
- 展示消费延迟（`latest_offset - last_received`）。

## 浏览器 / 前端接入（connect-web）

服务端已内置 CORS（默认 `--cors-origins=*`；生产环境请配置具体 origin，带凭证时不能使用 `*`）。

```ts
import { createClient } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { QueueService } from "./gen/agentqueue/v1/queue_connect";

const transport = createConnectTransport({ baseUrl: "http://localhost:9090" });
const client = createClient(QueueService, transport);

// 用 localStorage 保留稳定的 consumer id；刷新页面后服务端据此恢复。
let consumerId = localStorage.getItem("aq-consumer-id");
if (!consumerId) {
  consumerId = crypto.randomUUID();
  localStorage.setItem("aq-consumer-id", consumerId);
}

let lastOffset = Number(localStorage.getItem("aq-last-offset") ?? 0);

for await (const event of client.subscribe({ channel: "run-123", consumerId })) {
  if (event.opened) {
    // 服务端告诉你从哪继续；若发生截断会有 cursorExpired 事件
    lastOffset = Number(event.opened.resumeFrom) - 1;
  } else if (event.cursorExpired) {
    console.warn("token 已被保留策略清理", event.cursorExpired);
    lastOffset = Number(event.cursorExpired.earliestOffset) - 1;
  } else if (event.batch) {
    for (const token of event.batch.tokens) {
      render(new TextDecoder().decode(token.payload));
      lastOffset = Number(token.offset);
    }
    // 处理成功后再 ACK；刷新后可无状态续传。
    await client.ack({ channel: "run-123", consumerId, offset: BigInt(lastOffset) });
    localStorage.setItem("aq-last-offset", String(lastOffset));
  } else if (event.heartbeat) {
    // 可选：更新延迟显示
  }
}
```

> `for await` 所在函数抛错/页面卸载会自动取消流；重新进入时重复上面的 `subscribe` 即可续传。
> 若不想依赖服务端 ACK 状态，也可以把 `lastOffset` 存 `sessionStorage`/`localStorage`，重连时传 `fromOffset = lastOffset + 1`。

## Go 客户端接入

### 使用内置的可续传 Subscriber（推荐）

`client` 包提供了带自动重连、指数退避、offset 跟踪、ACK 的消费者封装：

```go
api := client.NewAPI(client.Dial(http.DefaultClient, "http://localhost:9090"))
sub := client.NewSubscriber(api, client.Config{
    Channel:    "run-123",
    ConsumerID: "worker-1",           // 稳定 id：崩溃/重启后按 ACK 续传
    OnCursorExpired: func(e *v1.CursorExpired) {
        log.Printf("gap: requested=%d earliest=%d skipped=%d", e.RequestedFrom, e.EarliestOffset, e.Skipped)
    },
})

err := sub.Run(ctx, func(ctx context.Context, tokens []*v1.Token) error {
    for _, token := range tokens {
        fmt.Print(string(token.Payload))
    }
    return nil // 返回 nil 后库会 ACK 本批最高 offset
})
```

`Run` 内部行为：断流/`io.EOF`/`Unavailable` 等可恢复错误 → 指数退避重连，请求 `from_offset = 最后收到的 offset + 1`；收到 `SubscribeOpened` 时校验并重置游标；支持 `SimulateDropAfter` 做断线演示。`client` 包的单元测试即覆盖这些场景。

### 使用生成的 Connect 客户端

```go
cc := v1connect.NewQueueServiceClient(connect.NewClient(
    connecthttp.NewTransport(http.DefaultClient, "http://localhost:9090"),
))
stream, err := cc.Subscribe(ctx, &v1.SubscribeRequest{
    Channel:    "run-123",
    ConsumerId: "worker-1",
    FromOffset: &lastReceived, // 上次处理到的 offset
})
for {
    event, err := stream.Receive()
    if errors.Is(err, io.EOF) { break }
    // 处理 event，记录 offset，重连时 from_offset = offset + 1
}
```

## CLI（aq）

```bash
aq publish  --addr http://127.0.0.1:9090 --channel c --text "hello"
aq publish  --channel c --idempotency-key run-1:1 --text "retry-safe"
printf 'a\nb\nc\n' | aq publish --channel c          # 从 stdin 逐行发布
aq subscribe --channel c --consumer-id me --from 1    # 实时消费 + 自动续传
aq subscribe --channel c --consumer-id me --drop-after 5   # 演示断线续传
aq ack       --channel c --consumer-id me --offset 42
aq describe  --channel c
aq list
aq create    --channel c --max-messages 5000 --ttl 30m
aq trim      --channel c --before 100
aq clear     --channel c                      # 清空 channel 全部保留 token（latest offset 不变）
aq reset     --channel c                      # 完整重置：offset 从 1 重新开始（省略参数则保留原保留策略）
aq reset     --channel c --max-messages 50000 --ttl 30m   # 重置并更新保留策略
aq ping      --addr http://127.0.0.1:9090   # 健康检查（容器 healthcheck 也用它）
```

默认 `--addr http://127.0.0.1:9090`。

## curl / 其他客户端

Unary RPC 可以直接用 Connect JSON 调用（bytes 字段用 base64，uint64 用字符串）：

```bash
# 发布
curl -sS -X POST http://localhost:9090/agentqueue.v1.QueueService/Publish \
  -H 'Content-Type: application/json' \
  -H 'Connect-Protocol-Version: 1' \
  -d '{"channel":"demo","token":{"payload":"aGVsbG8=","idempotencyKey":"demo:1"}}'
# {"offset":"1"}

# 查询 channel 水位
curl -sS -X POST http://localhost:9090/agentqueue.v1.QueueService/DescribeChannel \
  -H 'Content-Type: application/json' \
  -d '{"channel":"demo"}'

# server streaming 用 buf curl 最方便：
buf curl --protocol connect --schema proto --data '{"channel":"demo","fromOffset":"1"}' \
  http://localhost:9090/agentqueue.v1.QueueService/Subscribe
```

健康检查：

```bash
curl -s http://localhost:9090/healthz   # {"status":"ok",...}
```

## 配置

所有 flag 都有 `AGENT_QUEUE_` 前缀的环境变量（优先级：默认值 < 环境变量 < flag）。

| Flag | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `--listen` | `AGENT_QUEUE_LISTEN` | `:9090` | 监听地址 |
| `--log-level` | `AGENT_QUEUE_LOG_LEVEL` | `info` | debug/info/warn/error |
| `--log-format` | `AGENT_QUEUE_LOG_FORMAT` | `text` | text/json |
| `--heartbeat-interval` | `AGENT_QUEUE_HEARTBEAT_INTERVAL` | `15s` | 订阅空闲心跳间隔 |
| `--default-max-messages` | `AGENT_QUEUE_DEFAULT_MAX_MESSAGES` | `10000` | 自动创建 channel 的保留条数（0=不限） |
| `--default-ttl` | `AGENT_QUEUE_DEFAULT_TTL` | `1h` | 自动创建 channel 的 token TTL（0=不过期） |
| `--max-payload-bytes` | `AGENT_QUEUE_MAX_PAYLOAD_BYTES` | `65536` | 单 token 最大字节数 |
| `--default-max-batch` | `AGENT_QUEUE_DEFAULT_MAX_BATCH` | `32` | 订阅默认每帧 token 数 |
| `--max-batch` | `AGENT_QUEUE_MAX_BATCH` | `256` | 每帧 token 数硬上限 |
| `--max-batch-tokens` | `AGENT_QUEUE_MAX_BATCH_TOKENS` | `1000` | PublishBatch 单次最大条数 |
| `--cors-origins` | `AGENT_QUEUE_CORS_ORIGINS` | `*` | 允许的浏览器 origin（逗号分隔，空=关闭 CORS） |
| `--cors-allow-credentials` | `AGENT_QUEUE_CORS_ALLOW_CREDENTIALS` | `false` | 允许携带凭证（不能与 `*` 同用） |
| `--shutdown-timeout` | `AGENT_QUEUE_SHUTDOWN_TIMEOUT` | `10s` | 优雅停机超时 |
| `--read-header-timeout` | `AGENT_QUEUE_READ_HEADER_TIMEOUT` | `10s` | HTTP 头读取超时 |

示例：

```bash
AGENT_QUEUE_LISTEN=:8080 AGENT_QUEUE_DEFAULT_TTL=30m ./bin/agent-queue
./bin/agent-queue --listen=:8080 --cors-origins=http://localhost:5173 --log-format=json
```

## 开发

```bash
make test         # go test ./...
make test-race    # 带 race detector 的全部测试
make vet          # go vet
make generate     # 由 proto 重新生成 Go 代码（需 buf，插件会安装到 .tools/bin）
make build        # 构建 bin/agent-queue 与 bin/aq
make smoke        # 构建并跑端到端冒烟（真实二进制 + 真实网络 + 真实 agent 服务）
make docker       # 构建容器镜像
make compose-up   # docker compose up -d --build --wait
make compose-down # docker compose down
```

`scripts/smoke.sh` 会启动真实服务，验证：CLI 发布/消费、强制断流后自动续传（offset 连续不重）、ACK 后「刷新页面」无状态续传、幂等发布、describe/list/trim、Connect JSON 协议、CORS 预检、健康检查与优雅停机。

代码生成：`buf` + `protoc-gen-go` + `protoc-gen-connect-go`（版本见 Makefile）。生成的代码已提交，普通构建/测试不需要 buf。

测试分层：

- `internal/store`：内存 store 的 offset/保留/幂等/ACK/watch 并发单元测试；
- `internal/queue`：8 个 RPC 的 handler 测试（含真实 HTTP streaming 的续传/截断/心跳）；
- `client`：断线重连、offset 续传、ACK、退避的脚本化测试；
- `internal/integration`：整栈 HTTP 集成测试，覆盖「断开 → 重新发布 → 按 offset/按 ACK 续传 → 无丢失无重复」「保留策略截断」「CORS/心跳/幂等」「内置 Subscriber 自动重连 + ACK」等场景；
- `scripts/smoke.sh`（`make smoke`）：真实二进制 + 真实网络的端到端冒烟。

## 目录结构

```
agent-queue/
├── proto/agentqueue/v1/queue.proto   # 唯一协议定义
├── gen/agentqueue/v1/                # 生成的 pb + Connect 代码（已提交）
├── cmd/agent-queue/                  # 服务端入口
├── cmd/aq/                           # 调试/演示 CLI
├── client/                           # 带自动重连/续传/ACK 的 Go 消费者库
├── internal/
│   ├── store/                        # Store 接口 + 内存实现（可替换为持久化实现）
│   ├── queue/                        # QueueService handler（Subscribe 续传核心）
│   ├── config/                       # flag + env 配置
│   ├── transport/                    # HTTP 组装：CORS / 日志 / panic recovery / 健康检查
│   └── integration/                  # 整栈集成测试
├── scripts/smoke.sh                  # 真实二进制端到端冒烟测试
├── docker-compose.yml / .env.example # Docker Compose 部署（健康检查用 aq ping）
├── Makefile / Dockerfile / .dockerignore / buf.gen.yaml
└── README.md
```

## 设计说明与边界

**为什么 offset 续传而不是 WebSocket/断线缓冲？**
连接是有状态的、会断的；token 是应用层数据。把 token 按 channel 持久化在服务端（内存或未来的持久化 store），让「连接」只是消费视图，重连只要告诉服务端「我处理到哪了」，就能从任意位置恢复。offset 是唯一的续传凭据，天然幂等、可验证、可跨进程/跨语言。

**投递语义**
- 生产端：`idempotency_key` 存在时，同一 key 在保留窗口内不重复写入；
- 消费端：至少一次（at-least-once）。断线时最后一批可能重复投递，消费端按 offset 去重即可；`Ack` 单调，重复 ACK 安全。

**当前限制 / Roadmap**
- 存储为**单机内存**：进程重启后 channel 与 ACK 状态丢失（接入方可用持久化 `Store` 实现替换，接口已预留）；不支持多节点水平扩展/主备复制。
- 无鉴权 / TLS：默认面向内网或 sidecar 部署，建议在网关层加认证与 TLS。
- 慢消费者：依靠 TCP/HTTP 背压（`Send` 阻塞）与 retention 兜底；刻意不支持无限离线缓冲——断线期间的数据由 channel retention 决定可回放范围。
- 后续可做：WAL/文件存储、Redis/对象存储 store、channel 级 TTL 与大小双限制、消费组（同 consumer id 多实例竞争消费）、OpenTelemetry metrics。
