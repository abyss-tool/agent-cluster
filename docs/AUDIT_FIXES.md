# 审查修复记录（原工程静态审查 → 落地）

元宝对话第三轮的「静态暴力审查」只输出了报告、没有改文件。下表是本仓库把报告中的问题真正落到代码的记录，
每条都有对应单元测试（`cluster-core/src/test`、`cluster-a2a/src/test`）。

| 级别 | 问题 | 修复 | 测试 |
|---|---|---|---|
| P0 | `WellKnownCardServer` 用 `com.sun.net.httpserver`，Android 运行时没有该 JDK 模块 | 改为 `java.net.ServerSocket` 手写最小 HTTP/1.1（Android / JVM 通用） | `WellKnownCardServerTest`（真实回环 HTTP 请求） |
| P0 | 卡片声明 `HTTPJSON` 绑定，服务端却只认 JSON-RPC；`tasks/send` 是 A2A 0.x 方法名 | 默认绑定改为 `JSONRPC`，方法接受 1.x `message/send` 并兼容 0.x `tasks/send` | `card declares the JSONRPC binding…`、`bridges message-send…` |
| P0 | `securityRequirements` 是 `{}`，A2A 规范要求数组 | 改为 `JsonArray`，为空时不输出 | `securityRequirements is an array…` |
| P0 | 协商把协调者的 MIME / 并发也算进去，协调者未声明 `image/jpeg` 时 OCR 任务必然 `NO_CAPABLE_PEER` | 提议只取执行方（`remote`）的 skill MIME 与并发度；响应方按 mirror 得到反向视图 | `two nodes reach READY…`、`maxParallelTasks gates…` |
| P0 | `localCard` 是 `val`，`updateBeacon()` 后 CARD_RES 仍回旧卡，摘要必然不一致 | `HandshakeEngine` 改为通过 provider 读卡；新增 `ClusterNode.updateCard()`（cardVersion 严格递增） | `updateCard bumps the beacon digest…` |
| P1 | 周期 Beacon 会刷新在途握手的 nonce，迟到的 ACK 被判不匹配而震荡 | 在途期间沿用同一 session + nonce 重发 HELLO（幂等） | `periodic beacon during an in-flight handshake keeps the same nonce` |
| P1 | 已建立会话收到重放 HELLO 会被 `rememberNonce` 判成重放并打成 CLOSED | 同 nonce 的 HELLO 原样再 ACK，不改 session | `a replayed HELLO never resets…` |
| P1 | 对端 Beacon 尚未到达时收到 HELLO → `PEER_GONE`，双方可能都停在 CLOSED | `PEER_GONE` 触发立即重广播 Beacon，让对端发现本端后重新握手 | 握手测试多轮（见测试内的重复拓扑） |
| P0 | 握手状态机无串行化：Beacon 与 HELLO 在不同协程里各自「读状态 → 决策 → 写状态」，会交错出「双方都成为响应方」「就绪会话被拉回 CARD_RECEIVED」等死锁 | `HandshakeEngine` 入口加 Mutex，成为真正的顺序状态机 | `two nodes converge to READY under staggered starts`（60 轮交错启动） |
| P1 | 先于对端 Beacon 到达的 HELLO 被判 `PEER_GONE`；对端更早发出、本端更晚处理的 HELLO 会拆掉已就绪的会话 | `ClusterNode` 把这类 HELLO 暂存并在 Beacon 落表后按序回放；`HelloBody.targetCardDigest` 让响应方只在卡片真的变化时接受重新握手 | 同上 |
| P1 | Nearby 只在连接成功时发一次 Beacon，丢一次就永久发现不了 | 按 `beaconIntervalMillis` 向已连接端点重发 | 编译 + Lint（真机行为待验证） |
| P1 | `dispatch()` 没有 try/finally，取消 / 异常后 `inFlightTasks` 只增不减 | try/finally 统一收尾 | `timeout fails…`、`cancelling the dispatch coroutine…` |
| P1 | 分片缓冲无超时、无上限 | 抽出 `ChunkAssembler`：30 s 过期淘汰 + 256 个 chunkId 上限 | `stale partial chunks are evicted and bounded` |
| — | `settings.gradle.kts` 没有 `pluginManagement`，AGP 根本解析不到 | 补 `pluginManagement` + `dependencyResolutionManagement` | 整个工程可构建 |
| — | LAN 组播在沙箱 / 容器里 `joinGroup` 失败会让传输起不来 | 组播失败降级为 TCP 直连（`multicastEnabled=false`） | `a raw TCP peer exchanges…` |

## 已知边界

- `OpenTrustPolicy` 仅演示；LAN 明文未加密；无持久化 / SSE / push。
- Nearby 适配器只做了编译与 Lint，未在真机验证发现 / 连接 / Beacon 重发。
- 默认自动接受 Nearby 连接（`acceptConnection`），生产环境应接 `onAuthenticationToken` 做用户比对。
