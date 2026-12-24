# MyTinyMQ

一个基于 Go 的极简消息队列，支持内存队列、TCP 网络、分段消息持久化、ACK 确认、超时重投、消费者组和旧段清理。

## 功能

- **发布/消费**：`Publish` 往 topic 追加消息，`Consume` 按消费者组拉取消息
- **TCP 网络层**：一行一个 JSON 的协议，支持多客户端并发连接
- **消息持久化**：消息按段追加写到 `<topic>-<baseOffset>.log`，重启后从所有段恢复
- **分段存储**：当前段达到 `SegmentMaxBytes`（默认 1MB）时自动滚动到新段，段文件名带起始 offset
- **自动清理**：后台按所有消费者组的最小 `AckedOffset` 清理已全部确认的旧段，活跃段始终保留
- **ACK 确认**：消费者处理完消息后发送 ACK，Broker 记录消费进度，重启后不重复投递
- **超时重投**：已投递但未 ACK 的消息，超过 `DeliveryTimeout` 后重新变为可消费
- **消费者组**：不同组之间进度独立；同一组内多个消费者按 `BatchSize` 分摊消息
- **并发安全**：Broker 和 Topic 各自加锁，`go test -race` 全部通过
- **批量 ACK**：支持一次请求确认多个 Offset，减少网络往返与磁盘 IO
- **ACK 状态持久化（at-least-once）**：持久化连续水位线 `AckedOffset` 和乱序确认集合 `AckedSet`，重启后恢复确认状态，已确认消息不重复投递；投递语义仍是 at-least-once，超时未 ACK 会重投，不是端到端 exactly-once。

## 协议

基于 TCP，一行一个 JSON，`\n` 结尾。

**请求：**

```json
{"cmd": "publish", "topic": "A", "body": "hello"}
{"cmd": "consume", "topic": "A", "group": "groupA"}
{"cmd": "ack",     "topic": "A", "offset": 0, "group": "groupA"}
{"cmd": "ack",     "topic": "A", "offsets": [0, 1, 2], "group": "groupA"}
```

`group` 字段可选，不填时默认使用 `"default"` 组；批量 ACK 用 `offsets` 数组一次确认多个 offset。

**响应：**

```json
{"status": "ok", "offset": 0}
{"status": "ok", "message": [{"ID": 0, "Topic": "A", "Body": "hello", "Timestamp": "2026-12-01T10:00:00Z"}], "nextOffset": 1}
{"status": "error", "error": "topic not found"}
```

## 目录结构

```text
myTinyMQ/
├── main.go            # 启动入口
├── broker.go          # Broker / Publish / Consume
├── ack.go             # Ack / BatchAck 与 .meta 写入
├── network.go         # TCP 服务与协议处理
├── redelivery.go      # 超时重投后台循环
├── cleanup.go         # 旧段清理（保留策略）
├── Topic.go           # Topic / Segment / GroupState
├── message.go         # Message：一条消息的数据结构
├── protocol.go        # 网络协议：命令枚举、请求/响应结构
├── storage.go         # .log / .meta 的重启加载
├── broker_test.go     # Broker 核心测试
├── ack_test.go        # ACK 相关测试
├── segment_test.go    # 段命名、解析与滚动测试
├── storage_test.go    # 持久化与多段恢复测试
├── cleanup_test.go    # 清理策略测试
├── network_test.go    # TCP 网络层测试
├── redelivery_test.go # 超时重投测试
└── data/              # 持久化目录
    ├── <topic>-<baseOffset>.log  # 消息段文件，如 A-0000000000.log
    └── <topic>.meta              # 消费进度，{"groups": {...}}
```

## 运行

```bash
go run .
```
Broker 默认监听 :9092。

## 测试

```bash
go test -race -v ./...
```
测试覆盖：

- **基础功能**：基本发布和消费、网络层真实 TCP 连接测试
- **边界情况**：不存在的 topic、非法 offset、超长/空消息边界
- **多 Topic 隔离**：不同 topic 之间的消息与进度互不干扰
- **并发发布**：10 goroutine × 100 条消息并发写入，无数据竞争与丢失
- **消息持久化与多段恢复**：重启后按 `BaseOffset` 加载所有 `.log` 段，恢复消息顺序、`NextOffset` 和组状态
- **分段文件命名与解析**：`<topic>-<baseOffset>.log` 补零排序、旧格式兼容、round-trip
- **按大小滚段**：`SegmentMaxBytes` 触发新段；`<=0` 时关闭滚段
- **清理策略**：按所有组最小 `AckedOffset` 删除旧段、保留活跃段、无组不删
- **清理后重启与继续发布**：只加载剩余段，新组从 `FirstOffset` 消费，消息与 offset 索引保持对齐
- **ACK 持久化**：重启后从 `.meta` 恢复进度，不重复投递已确认消息
- **网络层集成**：模拟消费者真实连接、ACK 确认及客户端崩溃断开
- **超时重投**：未 ACK 的消息超时后，自动从 `Pending` 清除并重新消费
- **消费者组隔离**：组 A 的 ACK 进度完全不影响组 B
- **组内分摊与不重复**：同一组多消费者并发拉取，结合 `BatchSize` 实现不重叠的分摊
- **乱序确认过滤**：`AckedSet` 机制生效，消费者不会拿到已确认但前面有空洞的消息
- **批量 ACK**：一次请求合并多个 offset，减少网络往返与磁盘 IO 写入
- **乱序确认持久化**：模拟 ACK 带有空洞的场景，重启后验证 `AckedSet` 恢复，且不会再投递已确认的消息。

## 压测

```bash
go test -run '^$' -bench . -benchmem -count=3
```

说明：

- `BenchmarkPublish`：进程内一次 `Publish`（JSON 编码、追加写文件、段大小检查、内存追加），测试 128B/1KB body；不包含 TCP，不包含 fsync（当前实现还没有 fsync）
- `BenchmarkConsume`：`Consume` + `Ack` 各一次（`BatchSize=1`）；setup 阶段预写 `b.N` 条消息不计入耗时；包含 ACK 时 `.meta` 的覆盖写，不包含消费者业务处理
- `BenchmarkLoadFromDisk`：重启加载 10000 条消息（约 2 个段）的扫描耗时
- 不要在 `-race` 下跑压测；记录 go 版本、CPU、OS，多跑几次取中位数；不同机器/OS 的结果不能直接比较。

### 本地 Baseline（仅作参考）

- 环境：`go1.25.1 windows/amd64`，i7-13650HX，默认 `GOMAXPROCS=20`
- 命令：`go test -run '^$' -bench . -benchmem -count=3`（跑了 3 轮，共 9 个样本，取中位数）
- 范围：进程内 Broker API，不含 TCP，未开启 fsync；数字随机器/OS 变化，不要跨环境直接比较

| Benchmark | 中位数 | 换算 | 内存/op |
|---|---:|---:|---:|
| `BenchmarkPublish/body=128B` | 166.4 µs/op | ~6.0k ops/s | ~1.5 KB / 7 allocs |
| `BenchmarkPublish/body=1024B` | 171.6 µs/op | ~5.8k ops/s | ~1.5 KB / 7 allocs |
| `BenchmarkConsume`（Consume + Ack） | 164.3 µs/op | ~6.1k ops/s | ~1.5 KB / 10 allocs |
| `BenchmarkLoadFromDisk`（10000 条） | 16.77 ms/op | ~596k msg/s | 12.1 MB / 90k allocs |

观察：`Publish` 从 128B 到 1KB body 延迟几乎不变，说明当前瓶颈主要是每条消息的固定文件打开/关闭开销，而不是消息体大小；`Consume` 的数字包含 Ack 时的 `.meta` 覆盖写。

## 设计说明

### 为什么消息和消费进度分开存

消息是不可变的历史数据，消费进度是持续更新的状态。两者生命周期不同，存在同一文件会让日志追加和进度覆盖互相干扰。所以拆成 .log 和 .meta 两个文件：

- ```.log```：只追加，不修改
- ```.meta```：每次 ACK 覆盖写

这和 Kafka 的 ```__consumer_offsets``` 设计思路一致。

### 为什么 ACK 后不立即删消息

删除是破坏性的，消息一旦删掉就无法重放、无法排查。保留消息 + 记录 AckedOffset 是主流做法；本项目把删除延迟到「所有消费者组都确认过」之后再清理旧段（见下方「旧段清理」），而不是每次 ACK 就删。

### 一致性保证

写入顺序是：先写文件，成功后再改内存，保证进程内不会出现「内存有、磁盘没有」的脏状态。

但这里的「写磁盘」实际上是调用 `os.File` 写入，**没有 `fsync`**：数据通常停留在操作系统 page cache，进程崩溃一般能留下，但机器断电可能丢失最后写入的消息。`.meta` 由 `os.WriteFile` 覆盖写，也没有「临时文件 + rename」的原子替换；`loadFromDisk` 会全量扫描 `.log`，按行 JSON 解析，没有长度前缀/CRC 校验，损坏的行只能跳过。

因此当前保证的边界是「正常进程重启可恢复」；要做到断电级持久化，需要 fsync / group commit、原子替换 `.meta`，以及日志校验等（见「已知限制」）。

### 消息分段（Segment）

每个 topic 的消息不是永远写在一个 `.log` 里，而是按段存放：

```go
type Segment struct {
    BaseOffset int64
    Path       string
}
```

- `BaseOffset`：该段第一条消息的 offset
- 段文件名形如 `<topic>-<baseOffset>.log`，例如 `A-0000000000.log`、`A-0000001000.log`
- 文件名中的 offset 用 10 位补零，保证按字符串排序就是按 offset 排序

`Publish` 在写入新消息前会检查当前段文件大小：如果 `>= SegmentMaxBytes`（默认 1MB，`<=0` 关闭滚段），就用当前 `NextOffset` 作为新段的 `BaseOffset` 创建下一个段，然后写入新段。因此最后一个段总是当前活跃段，它不会被清理；检查发生在写入之前，所以一个段最多会超出阈值一条消息的大小。

重启时 `loadFromDisk` 把同一 topic 的段按 `BaseOffset` 排序、依次读取，合并恢复 `Messages`、`Segments` 和 `NextOffset`。

### 旧段清理（Retention）

后台 `startCleanupLoop` 每隔一分钟调用一次 `cleanup`。清理以「所有消费者组的最慢进度」为水位线：

1. 对该 topic 的所有 `GroupState`，取 `minAcked = min(g.AckedOffset)`；没有组时不清理
2. 从最老的段开始看：如果下一段的 `BaseOffset <= minAcked`（即当前段的 `endOffset <= minAcked`），说明所有组都已经确认完这段，可以删除该段文件
3. 最后一个活跃段永远保留；删除后更新 `Segments`
4. `Messages` 切片同步裁掉被删段对应的消息：`newFirst - oldFirst` 条，并让 `FirstOffset()` 指向新的最老 offset

这条水位线依赖 `AckedOffset` 的语义：它只表示「连续确认通过的 prefix」，乱序 ACK 留在 `AckedSet` 里的空洞不会推高它，因此不会误删还没被某个组确认的消息。新建消费者组时，`AckedOffset` 初始化为 `FirstOffset()`，从当前最老的可消费消息开始，而不是从 0 开始。

`FirstOffset()` 是当前最老可用消息的 offset。`Consume` 中扫描使用 `start = max(g.AckedOffset, t.FirstOffset())`，并用 `t.Messages[i - t.FirstOffset()]` 取消息，保证删掉旧段后偏移和切片下标仍然对齐。

### 消费者组模型

```GroupState``` 结构：

```go
type GroupState struct {
    AckedOffset int64
    Pending     map[int64]time.Time
    AckedSet    map[int64]bool
}
```

`GroupState` 只存在于内存；真正落盘的是 `<topic>.meta` 里每个组的 `offset`（即 `AckedOffset`）和 `acked_set`。`Segment.BaseOffset` 是段文件第一条消息的 offset（存储布局信息），不是消费进度；清理旧段时删除文件并推进 `FirstOffset()`，不会改写已有段的 `BaseOffset`。

#### AckedOffset 与 AckedSet

`AckedOffset` 表示“从 0 开始，连续确认到哪”。它只推**连续前缀**，不推最大值。

为什么需要 `AckedSet`：ACK 到达的顺序可能是乱序的。比如先 ACK 5，再 ACK 3，此时 offset 4 还没确认，`AckedOffset` 不能推到 6，否则 4 就永远丢了。

`AckedSet` 兜住那些“已经确认、但前面还有空洞、暂时推不动 `AckedOffset`”的 offset。等前面的空洞补上后，循环会一次性把它们推进 `AckedOffset`，并从集合里删掉。

`Consume` 扫描时同时跳过两类消息：
- `AckedSet` 里的（已确认，只是水位线还没推过来）；
- `Pending` 里未超时的（已分发，正在处理）。

这三者配合，既不会重复投递已确认的消息，也不会丢掉有空洞的确认。

### 超时重投

后台 goroutine 每秒扫描一次所有组的 `Pending`，超过 `DeliveryTimeout` 的条目从 `Pending` 中删除，让它们重新变为可消费。

这实现了至少一次（at-least-once）语义：消息可能被重复投递，但不会丢。

### 为什么 `Consume` 不接收 offset 参数

在这个模型下，消费位置由 `AckedOffset` 和 `Pending` 共同决定，消费者不需要也不应该指定从哪读。这是"Broker 分发"模型，而不是 Kafka 那种"消费者自己维护 offset"的模型。

Kafka 有分区概念，一个分区同一时间只有一个消费者，所以消费者自己维护 offset 是安全的。我们没有分区，如果消费者自己传 offset，多个消费者会抢同一段，所以选择 Broker 分发。

### 可配置参数

`Broker` 上有三个可配置字段：

- `DeliveryTimeout`：超时重投的阈值，默认 5 秒；
- `BatchSize`：每次 `Consume` 最多返回多少条，默认 100；
- `SegmentMaxBytes`：段文件大小阈值，默认 1MB（`1 << 20`）；`<=0` 表示关闭自动滚段。

测试里通过 `newTestBroker` 设短超时（200ms），避免测试跑 5 秒。

### 配置归属

`BatchSize`、`DeliveryTimeout` 和 `SegmentMaxBytes` 都是 Broker 级配置，因为它们是"消费/存储行为"的参数，不属于某个 topic：
- `DeliveryTimeout`：超时重投的阈值，默认 5 秒；
- `BatchSize`：每次 `Consume` 最多返回多少条，默认 100；
- `SegmentMaxBytes`：段文件大小阈值，默认 1MB。

`Topic` 不再持有这些字段。创建 `Topic` 时也不再复制它们，避免"同一值存两处"的隐患。

### 构造函数

- `NewBroker(dataDir, deliveryTimeout, batchSize)`：初始化 Broker（`SegmentMaxBytes` 默认 1MB）；
- `NewTopic(name, dataDir)`：初始化 Topic 的公共字段（路径、GroupStates 等），并自动创建 `BaseOffset=0` 的第一个段。

`Publish` 和 `loadFromDisk` 都通过 `NewTopic` 创建 Topic，避免字段初始化在多个地方各写一遍。

`loadFromDisk` 中调用 `loadTopic`，会按段文件名恢复 `Segments`、`Messages`、`NextOffset` 和 `GroupStates`，不再需要手动设置消息列表。

### `.meta` 的存储结构演进
为了支持乱序 ACK，`.meta` 文件的 JSON 结构从单一的 int64 水位线升级为了对象结构：

```json
{
  "groups": {
    "groupA": {
      "offset": 5,
      "acked_set": [6, 7, 9]
    }
  }
}
```

这种“内存 Map ↔ 磁盘 Array”的双向映射设计，既保证了内存中快速判定（O(1)），又保证了磁盘存储的紧凑性。

## 已知限制

- 旧段只能在所有消费者组都确认后由后台清理；如果某个组长期停留在低 `AckedOffset`，旧段会一直保留；清理周期固定为 1 分钟，暂不支持按时间/TTL 的策略；
- 没有 fsync / group commit：写入停留在 page cache，机器断电可能丢失最后的消息；`.meta` 用 `os.WriteFile` 覆盖写，不是「临时文件 + rename」的原子替换；
- 日志文件没有长度前缀/CRC，`loadFromDisk` 只能跳过损坏的 JSON 行；恢复是全量扫描，没有索引；
- `Messages` 在内存中保留一份消息副本，和磁盘构成双份占用；
- 暂无压测数据（生产/消费 TPS、P50/P99、恢复耗时）；
- 不支持消费者主动拒绝（NACK），只能靠超时重投；
- 不支持 seek / 重放历史消息，消费者只能从 `AckedOffset` 往后读；
- `Pending` 里的消息只能靠超时清理，消费者 ACK 后才能从 `Pending` 移除；
- 单机版，没有分布式协调，`Broker` 重启后 `Pending` 会丢失（未 ACK 的消息会重新可消费，但已投递未 ACK 的"投递状态"不保留）；
- 未实现认证、限流、压缩；
- 没有分区，一个 topic 的消费顺序由单机保证。

## 后续可扩展方向

- NACK + 死信队列：消费者主动拒绝的消息进入死信；
- 按时间 / TTL 的清理策略：例如只保留最近 N 天；
- fsync / group commit：批量刷盘，兼顾延迟与吞吐；
- 日志格式升级：长度前缀 + CRC 校验、稀疏索引，提升恢复速度和完整性；
- 压测基准：生产/消费 TPS、P50/P99、持久化开销；
- 消息压缩：对 `.log` 文件做压缩；  
- 分区支持：一个 topic 分多个 partition，每个 partition 独立消费；
- 分布式部署：多机 Broker + 一致性协议（Raft）。

# License
仅用于个人学习。