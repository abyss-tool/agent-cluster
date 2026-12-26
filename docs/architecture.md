# 架构说明

## 分层

```
┌─────────────────────────────────────────────────────────┐
│ 宿主 App / Kiora AgentRuntime / ADK Agent                │
│   registerSkillHandler() · dispatch() · events            │
├─────────────────────────────────────────────────────────┤
│ ClusterNode（门面）                                      │
│   ├─ HandshakeEngine     握手状态机 / nonce / lease      │
│   ├─ CapabilityNegotiator 协议、MIME、skill、数据策略交集 │
│   ├─ PeerRegistry         成员表、TTL、心跳、卡片缓存     │
│   ├─ ClusterRouter        选点、重试、取消传播            │
│   └─ TaskDispatcher       taskId → Deferred<TaskResult>  │
├─────────────────────────────────────────────────────────┤
│ wire/  ClusterFrame · Beacon · ChunkedFrames · Json       │
├─────────────────────────────────────────────────────────┤
│ ClusterTransport（接口）                                 │
│   ├─ LanTransport       UDP 组播 + TCP JSONL（纯 JVM）   │
│   ├─ NearbyTransport    Nearby Connections（Android）    │
│   └─ InMemoryTransport  单进程演示 / 单元测试            │
└─────────────────────────────────────────────────────────┘
```

`cluster-core` 全部是纯 Kotlin/JVM：不引用 `android.*`、不引用 `com.sun.net.httpserver`、不引用 GMS。传输、信任策略、选点策略都是接口，宿主可以整体替换。

## 为什么广播只发 Beacon

- UDP 包超过 MTU 会分片，组播分片在移动网络/Wi-Fi 上丢失率高，Beacon 控制在 1 KB 内。
- Nearby Connections 的 BYTES 载荷单包上限约 32 KB；Agent Card 带 skills、附件 MIME、安全声明后可能超过，而且发现阶段应该尽量轻量。
- 因此广播只携带 `cardDigest`（SHA-256 风格摘要，由宿主计算或由本库 helper 生成）与 `cardVersion`，完整卡片走 `CARD_REQ/CARD_RES`，接收方校验摘要后再信任。卡片变更时递增 `cardVersion` 并重播 Beacon。

## 帧与分片

所有线上消息是同一个 `ClusterFrame`：

```json
{
  "v": 1, "id": "...", "session": "...", "from": "phone_01", "to": "car_01",
  "type": "TASK_RESULT", "ts": 1730000000000, "nonce": "...",
  "body": { "...": "按 type 解释的 JsonObject" },
  "chunk": { "id": "...", "index": 0, "total": 3 }
}
```

`body` 用 `JsonObject` 而不是 sealed class 多态，是为了避免不同 `kotlinx.serialization` 版本的 `classDiscriminator` 差异，也方便非 Kotlin 设备（车机、IoT）直接拼 JSON。

`ChunkedFrames.split()` 把完整帧序列化为 UTF-8 → Base64 → 按 `maxFrameBytes` 切成 ASCII 片段 → 生成一组带 `chunk` 的帧；`assemble()` 收集齐后还原 Base64 并反序列化。LAN 默认按 16 KB 切，Nearby 默认按 24 KB 切（留出 Nearby 自身开销和 JSON 头）。分片本身不重传：丢片即整帧作废，由上层 `TaskDispatcher` 超时重试，保持实现简单。

## 状态与并发

- `PeerRegistry` 用 `Mutex` 保护 `MutableStateFlow<ClusterSnapshot>`，所有状态变更都是 `update{}`，对外只读。
- 每个会话一个 `sessionId`；握手期 nonce 集合按时间窗去重，防重放窗口默认 5 分钟。
- `TaskDispatcher` 用 `CompletableDeferred<TaskResult>` 挂起等待，`withTimeoutOrNull` 兜底；取消会向远端发 `TASK_CANCEL`，但远端是否真的停止取决于宿主 handler 是否响应协程取消（与 Kiora 的取消传播约束一致）。
- 本地 skill handler 在 `SupervisorJob` 作用域内执行，一个任务失败不会拖垮节点。

## 安全边界

1. 发现层：集群 ID 不匹配直接丢弃；`OpenTrustPolicy` 只应在 demo 使用。
2. 握手层：PIN/token 证明、nonce 重放检测、`cardDigest` 校验，可选 JWS 签名（接口留空）。
3. 协商层：`DataPolicy` 取双方更严格者，避免把 `LOCAL_ONLY` 的数据派给 `CLOUD_OK` 的节点。
4. 执行层：文件类 Part 只传 `uri + sha256 + size` 引用或内联字节，是否读取、是否外发仍由宿主授权（Kiora 的 `ToolAuthorizer` / `ModelRequestPolicy` 在这里复用）。
5. 传输层：LAN 是明文 TCP；生产环境请在外层套 TLS 或只在可信网段使用。Nearby 本身是加密链路，但仍要做应用层身份认证。

## 与 Kiora 既有模块的关系

| Kiora 模块 | 本模块对接点 |
| --- | --- |
| `a2a` | `cluster-a2a` 让端侧节点变成标准 A2A 对端；已连接的远端 Peer 可注册为静态成员 |
| `core` | `ClusterNode` 可包装成一个 `AgentTool`，由 `ActiveToolSelector` 控制可见性 |
| `document-ocr` / `speech` / `embedding` / `face` | 只作为 skill 声明与 handler 实现，核心不依赖 |
| `InferenceCoordinator` / `ModelRequestPolicy` | 宿主在 skill handler 内调用，集群层不代替做资源决策 |
