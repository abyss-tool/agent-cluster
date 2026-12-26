# 接入 Kiora / ADK

Kiora 的 `a2a` 模块从目标 Agent 的 `/.well-known/agent-card.json` 发现接口与 skill，并把每个 skill 生成本地 `AgentTool`；本模块要做的就是让「临时设备集群」在这条链路上看起来像一个正常 A2A 对端。

## 1. 暴露端侧节点为 A2A 对端

在手机或车机上启动 `WellKnownCardServer`（`cluster-a2a`，JDK `HttpServer`，纯 JVM）：

```kotlin
val publisher = A2aCardPublisher(
    localCard = card,
    lanHost = "192.168.1.23",
    port = 8765,
)
val server = WellKnownCardServer(publisher, node)
server.start()
```

它提供：

- `GET /.well-known/agent-card.json`：A2A 1.x 卡片，字段为 `name / description / version / supportedInterfaces / capabilities / defaultInputModes / defaultOutputModes / skills`；`supportedInterfaces[0]` 指向 `http://<lanHost>:<port>/`，`protocolBinding = "HTTPJSON"`，`protocolVersion = "1.0"`。
- `POST /`：接受 JSON-RPC 风格的 `tasks/send`，把 `params.message.parts` 转成 `ClusterTask`，通过 `ClusterNode.dispatch()` 在集群里选点执行，再把 `TaskResult` 包装成 A2A `Task` + `artifacts` 返回。

Host 里的 `lanHost` 必须是**手机可访问的地址**，不要写 `localhost`；Debug 包需要允许局域网明文 HTTP，Release 应走 HTTPS。

Kiora 宿主侧无需改动：

```kotlin
val connection = A2aPeerConnector.discoverConnection(
    agentCardUrl = "http://192.168.1.23:8765/.well-known/agent-card.json",
)
val tools = if (connection.skills.isEmpty()) {
    listOf(A2aDelegateTool(connection.peer))
} else {
    connection.skillTools()
}
val runtime = AgentRuntime(model = myModel, tools = tools + localTools, ...)
```

于是「让车机 OCR 识别这张票据」会变成模型可选的工具调用，实际执行落到集群里声明了 `document-ocr` 的那台设备。

## 2. 把已有 A2A 远端注册成静态 Peer

反向也成立：Kiora 已经连上的服务器 / 业务系统 Agent，可以作为一个不参与广播的固定成员加入路由，让集群任务也能委派出去。

```kotlin
// 伪代码：宿主层把 A2aPeerConnector 的结果映射成 Cluster Card
val remoteCard = AgentCard(
    name = "企业知识库 Agent",
    version = "1.0",
    device = DeviceProfile("server_kb_01", DeviceType.SERVER, "A2A 1.x"),
    skills = connection.skills.map { it.toAgentSkill() },
    cluster = ClusterExtension(clusterId, roles = setOf(ClusterRole.WORKER),
                               static = true, dataPolicy = DataPolicy.CLOUD_OK),
)
peerRegistry.registerStatic(remoteCard, StaticPeerHandle(connection.peer))
```

`registerStatic` 跳过握手与心跳，直接置为 `READY`；`ClusterRouter` 会按同样的 skill/MIME/数据策略规则选它。这样「临时设备集群」和「常驻 A2A 服务」在调度层是同一套抽象。

## 3. 包成 Kiora AgentTool

如果不想走 HTTP，也可以在宿主里把 `ClusterNode.dispatch` 包成一个 `AgentTool`：

```kotlin
class ClusterDelegateTool(private val node: ClusterNode) : AgentTool {
    override val definition = ToolDefinition(
        name = "delegate_to_device_cluster",
        description = "把任务交给同一局域网里的其他设备 Agent 执行",
        // parameters: skillId, text, timeoutMillis
    )
    override suspend fun execute(call: ToolCall): ToolOutput {
        val result = node.dispatch(call.requirement(), call.draft())
        return ToolOutput.text(result.summary())
    }
}
```

工具是否本轮可见仍交给 `ActiveToolSelector`，敏感操作仍走 `ToolAuthorizer`；集群层不做用户授权，也不判断资料能不能外发——`DataPolicy.CLUSTER_OK` 之类声明只是协商约束，实际外发策略由 `ModelRequestPolicy` 与宿主决定。

## 4. 未覆盖的 A2A 能力

- 无 SSE / `tasks/sendSubscribe`：长任务在 HTTPJSON 桥里是同步等待，超时返回 `FAILED`；如需进度，在集群内用 `TASK_PROGRESS` 事件再自行映射到 SSE。
- 无 push notification / webhook。
- A2A 附件（inline file ≤ 10 MiB）通过 `TaskPart.FILE_INLINE` 承载，序列化后走分片；`FILE_REF` 需要宿主提供可核验的文件 ID 读取器，不能直接接受模型提交的任意 `content://` URI。
- `contextId` 在集群任务里保留，但不做跨设备会话持久化。

## 5. 验证顺序建议

1. `gradle :sample:run`：用 `InMemoryTransport` 验证握手 / 协商 / 分派 / 回传的纯逻辑。
2. 两台 JVM 机器跑 `LanTransport`：抓 UDP Beacon 与 TCP 帧，验证摘要校验、心跳剔除、大帧分片。
3. Android 真机跑 `cluster-nearby`：先验证权限与无线开关，再验证 PIN 握手。
4. 最后接 `WellKnownCardServer`，用 Kiora Demo 的「Agent Card URL」入口发起一次真实委托。
