# MyTinyMQ

一个基于 Go 的极简消息队列，支持内存队列、TCP 网络、消息持久化、ACK 确认、超时重投和消费者组。

## 功能

- **发布/消费**：`Publish` 往 topic 追加消息，`Consume` 按消费者组拉取消息
- **TCP 网络层**：一行一个 JSON 的协议，支持多客户端并发连接
- **消息持久化**：每条消息追加写到 `.log` 文件，重启后从磁盘恢复
- **ACK 确认**：消费者处理完消息后发送 ACK，Broker 记录消费进度，重启后不重复投递
- **超时重投**：已投递但未 ACK 的消息，超过 `DeliveryTimeout` 后重新变为可消费
- **消费者组**：不同组之间进度独立；同一组内多个消费者按 `BatchSize` 分摊消息
- **并发安全**：Broker 和 Topic 各自加锁，`go test -race` 全部通过
- **批量 ACK**：支持一次请求确认多个 Offset，减少网络往返与磁盘 IO
- **精确一次语义**：不仅持久化连续水位线 `AckedOffset`，还将乱序确认集合 `AckedSet` 序列化落盘。重启后完美恢复所有确认状态，彻底杜绝已确认消息的重复投递。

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
├── broker.go          # Broker：管理所有 Topic，对外提供 Publish/Consume/Ack
├── Topic.go           # Topic：消息列表、offset、ACK 进度
├── message.go         # Message：一条消息的数据结构
├── protocol.go        # 网络协议：命令枚举、请求/响应结构
├── storage.go         # 元数据（GroupMeta / MetaData）持久化结构
├── broker_test.go     # 单元测试 + 集成测试
├── network_test.go    # 网络层真实 TCP 测试
└── data/              # 持久化目录
    ├── <topic>.log    # 消息日志，一行一个 JSON
    └── <topic>.meta   # 消费进度，{"groups": {...}}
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
- **消息持久化**：重启后自动从 `.log` 恢复所有消息
- **ACK 持久化**：重启后从 `.meta` 恢复进度，不重复投递已确认消息
- **网络层集成**：模拟消费者真实连接、ACK 确认及客户端崩溃断开
- **超时重投**：未 ACK 的消息超时后，自动从 `Pending` 清除并重新消费
- **消费者组隔离**：组 A 的 ACK 进度完全不影响组 B
- **组内分摊与不重复**：同一组多消费者并发拉取，结合 `BatchSize` 实现不重叠的分摊
- **乱序确认过滤**：`AckedSet` 机制生效，消费者不会拿到已确认但前面有空洞的消息
- **批量 ACK**：一次请求合并多个 offset，减少网络往返与磁盘 IO 写入
- **乱序确认持久化**：模拟 ACK 带有空洞的场景，重启后验证 `AckedSet` 恢复，且不会再投递已确认的消息。

## 设计说明

### 为什么消息和消费进度分开存

消息是不可变的历史数据，消费进度是持续更新的状态。两者生命周期不同，存在同一文件会让日志追加和进度覆盖互相干扰。所以拆成 .log 和 .meta 两个文件：

- ```.log```：只追加，不修改
- ```.meta```：每次 ACK 覆盖写

这和 Kafka 的 ```__consumer_offsets``` 设计思路一致。

### 为什么 ACK 后不删消息

删除是破坏性的，消息一旦删掉就无法重放、无法排查。保留消息 + 记录 AckedOffset 是主流做法，代价是需要额外的清理机制（本项目暂未实现）。

### 一致性保证

写入顺序是：先写磁盘，成功后再改内存。这样内存和磁盘始终一致，不会出现“内存有、磁盘没有”的脏状态。

### 消费者组模型

```GroupState``` 结构：

```go
type GroupState struct {
    AckedOffset int64
    Pending     map[int64]time.Time
    AckedSet    map[int64]bool
}
```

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

`Broker` 上有两个可配置字段：

- `DeliveryTimeout`：超时重投的阈值，默认 5 秒；
- `BatchSize`：每次 `Consume` 最多返回多少条，默认 100。

测试里通过 `newTestBroker` 设短超时（200ms），避免测试跑 5 秒。

### 配置归属

`BatchSize` 和 `DeliveryTimeout`都是 Broker 级配置，因为它们是"消费行为"的参数，不属于某个 topic：
- `DeliveryTimeout`：超时重投的阈值，默认 5 秒；
- `BatchSize`：每次 `Consume` 最多返回多少条，默认 100。

`Topic` 不再持有这两个字段。创建 `Topic` 时也不再复制它们，避免"同一值存两处"的隐患。

### 构造函数

- `NewBroker(dataDir, deliveryTimeout, batchSize)`：初始化 Broker；
- `NewTopic(name, dataDir)`：初始化 Topic 的公共字段（路径、GroupStates 等）。

`Publish` 和 `loadFromDisk` 都通过 `NewTopic` 创建 Topic，避免字段初始化在多个地方各写一遍。

注意：`loadFromDisk` 恢复消息后，需要手动设置 `t.Messages = msgs` 和 `t.NextOffset = int64(len(msgs))`，因为构造函数不接收这两个字段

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

- ACK 之后不删消息，消息文件不清理，长期运行会一直增长；
- 不支持消费者主动拒绝（NACK），只能靠超时重投；
- 不支持 seek / 重放历史消息，消费者只能从 `AckedOffset` 往后读；
- `Pending` 里的消息只能靠超时清理，消费者 ACK 后才能从 `Pending` 移除；
- 单机版，没有分布式协调，`Broker` 重启后 `Pending` 会丢失（未 ACK 的消息会重新可消费，但已投递未 ACK 的"投递状态"不保留）；
- 未实现认证、限流、压缩；
- 没有分区，一个 topic 的消费顺序由单机保证。

## 后续可扩展方向

- NACK + 死信队列：消费者主动拒绝的消息进入死信；
- 消息文件分段 + 清理策略：按大小或时间分段，删除旧段；
- 消息压缩：对 `.log` 文件做压缩；  
- 分区支持：一个 topic 分多个 partition，每个 partition 独立消费；
- 分布式部署：多机 Broker + 一致性协议（Raft）。

# License
仅用于个人学习。