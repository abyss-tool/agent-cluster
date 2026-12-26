# kiora-cluster — 端侧 Agent 发现与握手模块

> **仓库来源**：元宝分享链 https://yb.tencent.com/s/eJJBCwi4mFdj （「端侧多 Agent 发现与握手」）交付的 `kiora-cluster` 工程，
> 落库到 `abyss-tool` 为 `agent-cluster`。原工程「未编译验证」且其自带的静态审查报告列出的 P0/P1 问题**当时并未改进文件**；
> 本仓库已把这些修复落到代码并补齐单元测试，修复清单见 `docs/AUDIT_FIXES.md`。


把手机、平板、车机、IoT 设备上的 ADK Agent 临时组成一个「设备集群」：在局域网或 Nearby Connections 上广播 **Agent Card 摘要**，完成设备间握手与能力协商，按 skill 分派任务、回传结果。

它补齐 Kiora `a2a` 模块之前的一环：Kiora 解决的是「已知 Agent Card URL 之后怎么委托」，本模块解决「这张网里有哪些 Agent、能不能信、能力对不对得上、该派给谁」。二者通过 `cluster-a2a` 桥接：端侧节点对外暴露标准 `/.well-known/agent-card.json`，Kiora 的 `A2aPeerConnector.discoverConnection()` 可以直接把它当作一个 A2A 对端。

> 状态：源码骨架，按 Kiora 的分层习惯写成「纯 Kotlin/JVM core + 可插拔传输 + 可选 Android 适配器」。**未编译、未真机验证**，API 与依赖版本请按你的工程环境自行调整。

## 模块

| 模块 | 依赖 | 作用 |
| --- | --- | --- |
| `cluster-core` | 纯 JVM | Agent Card、帧协议、握手状态机、能力协商、Peer 表、路由、任务分派与结果回传 |
| `cluster-lan` | JVM / Android 可用 | UDP 组播 Beacon + TCP JSONL 链路，含大帧分片 |
| `cluster-nearby` | Android + GMS | Nearby Connections `P2P_CLUSTER` 适配器，处理 32 KB BYTES 限制 |
| `cluster-a2a` | 纯 JVM | 暴露 A2A 1.x Agent Card / `tasks/send` 桥，让 Kiora 或任意 A2A 客户端发现集群节点 |
| `sample` | 纯 JVM | 无网络的两节点演示：发现 → 握手 → 协商 → 分派 → 回传 |

核心层不依赖 Android UI、不依赖 Nearby、不依赖任何推理引擎；OCR、语音、嵌入、人脸识别仍由宿主按 Kiora 的可选模块接入，只在 Agent Card 的 skills 里声明。

## 快速开始

```kotlin
val card = AgentCard(
    name = "车机 OCR Agent",
    description = "识别票据、路牌与仪表盘文字",
    version = "0.1.0",
    device = DeviceProfile(
        deviceId = "car_headunit_01",
        deviceType = DeviceType.CAR_HEADUNIT,
        platform = "Android 14",
    ),
    skills = listOf(
        AgentSkill(
            id = "document-ocr",
            name = "票据识别",
            description = "输入图片，输出逐行文字与位置",
            tags = listOf("ocr", "vision", "on-device"),
            inputModes = listOf("image/jpeg", "image/png", "text/plain"),
            outputModes = listOf("application/json", "text/plain"),
        )
    ),
    defaultInputModes = listOf("text/plain", "image/jpeg"),
    defaultOutputModes = listOf("application/json", "text/plain"),
    cluster = ClusterExtension(
        clusterId = "living-room-cluster",
        roles = setOf(ClusterRole.WORKER),
        dataPolicy = DataPolicy.CLUSTER_OK,
        maxParallelTasks = 2,
    ),
)

val node = ClusterNode(
    localCard = card,
    transport = LanTransport(port = 8790, multicastGroup = "239.255.42.99"),
    trustPolicy = PinTrustPolicy(pin = "483920"),
)
node.registerSkillHandler("document-ocr") { task ->
    TaskResult.completed(task.taskId, artifacts = listOf(TaskArtifact.text("识别完成：合计 128.00 元")))
}
node.start()

val result = node.dispatch(
    requirement = TaskRequirement(
        skillId = "document-ocr",
        inputModes = listOf("image/jpeg"),
        dataPolicy = DataPolicy.CLUSTER_OK,
        timeoutMillis = 30_000,
    ),
    draft = ClusterTaskDraft(
        skillId = "document-ocr",
        parts = listOf(TaskPart.Text("识别这张票据")),
    ),
)
println(result.state)
node.stop()
```

Android 侧换成 Nearby（权限与开关检查由宿主处理）：

```kotlin
val node = ClusterNode(card, NearbyTransport(context, serviceId = "dev.kiora.cluster"))
```

## 协议概要

1. **广播**：Beacon 只带 `deviceId / clusterId / cardDigest / cardVersion / 传输 hint / TTL / 能力标签`，约几百字节。UDP 组播与 Nearby 的 32 KB BYTES 上限都放不下完整 Agent Card，因此完整卡片在握手阶段用 `CARD_REQ / CARD_RES` 拉取。
2. **握手**：`HELLO(nonceA) → HELLO_ACK(nonceA, nonceB) → CARD_REQ/CARD_RES → NEGOTIATE/NEGOTIATE_ACK → READY`。TrustPolicy 校验 clusterId、PIN/token、nonce 重放与卡片摘要。
3. **协商**：协议版本取共同最高、输入输出 MIME 取交集、skill 取交集、数据外发策略取更严格者，产出 `AgreedCapabilities` 并绑定一个 lease。
4. **任务**：`TASK_ASSIGN → TASK_ACCEPT → (TASK_PROGRESS) → TASK_RESULT | TASK_ERROR | TASK_CANCEL`，`taskId` 幂等，`contextId` 跨任务保留会话上下文。
5. **保活**：`HEARTBEAT` 续租，`BYE` 主动退群，超过 lease 未收到心跳的节点从 Peer 表剔除。

完整字段与状态机见 `docs/protocol.md`，帧分片与安全边界见 `docs/architecture.md`。

## 构建

JDK 17、Gradle 8.9+：

```bash
gradle :cluster-core:build :cluster-lan:build :cluster-a2a:build :sample:run
# Android 模块按需构建（需要 Android SDK compileSdk 35 与 GMS）：
gradle :cluster-nearby:assembleDebug -PwithNearby=true
# 发布到 mavenLocal 供 Kiora 宿主引用：
gradle :cluster-core:publishToMavenLocal :cluster-lan:publishToMavenLocal :cluster-a2a:publishToMavenLocal
```

坐标：`dev.kiora:kiora-cluster-core:0.1.0-SNAPSHOT`、`kiora-cluster-lan`、`kiora-cluster-a2a`、`kiora-cluster-nearby`。仓库没有附带 `gradle-wrapper.jar`，使用本机 Gradle，或先执行 `gradle wrapper --gradle-version 8.9`。

## 接入 Kiora / ADK

- 用 `cluster-a2a` 的 `WellKnownCardServer` 把集群节点发布成 A2A 1.x 端点；Kiora 宿主按现有方式 `A2aPeerConnector.discoverConnection(agentCardUrl)`，卡片里的每个 skill 会自动变成模型可调用的工具。
- 反向：把 Kiora 已连接的远端 A2A Agent 作为一个「静态 Peer」注册到 `PeerRegistry`，让集群路由也能把任务派给服务器或业务系统里的 Agent；示例见 `docs/kiora-integration.md`。
- 集群内的任务结果遵循 A2A 的 Task / Artifact / TaskState 语义，便于后续接 SSE、推送通知或持久化。

## 边界与风险（请务必先看）

- **信任模型**：局域网默认「可发现但不可信」，必须配置 `PinTrustPolicy` 或自定义 `TrustPolicy`；示例中的 `OpenTrustPolicy` 仅供演示。帧签名 / mTLS / 端到端加密只留了扩展点，未实现。
- **网络**：UDP 组播通常不出网段、不跨 VLAN；Nearby 需要蓝牙/Wi-Fi 开启与相应运行时权限，且新版系统不再自动打开无线开关。
- **能力真实性**：Agent Card 是声明，不是承诺。协商只校验声明的一致性，实际能力、模型是否加载、资源是否够用由宿主 handler 负责。
- **未实现**：mDNS/DNS-SD、跨网段中继、任务持久化与断点续传、A2A SSE / push notification、多进程 Peer 表、真实加密套件、Nearby FILE/STREAM 载荷、电量与推理资源协调（可对接 Kiora `InferenceCoordinator`）。
- **编译状态**：本仓库未执行编译与测试；`sample` 用 `InMemoryTransport` 走通纯逻辑链路，方便你替换成真实传输后逐段验证。

## 目录

```
cluster-core/src/main/kotlin/dev/kiora/cluster/
  model/       AgentCard / Task / 结果与产物
  wire/        ClusterFrame / Beacon / 分片编解码
  transport/   ClusterTransport 接口 / InMemoryTransport
  trust/       TrustPolicy
  discovery/   PeerRegistry / PeerState
  handshake/   CapabilityNegotiator / HandshakeEngine
  routing/     SelectionPolicy / ClusterRouter
  ClusterNode.kt   门面 API
docs/          架构、协议、Nearby 适配、Kiora 接入说明
```
