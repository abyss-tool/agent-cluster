# 线协议 v1

## 常量

| 项 | 值 |
| --- | --- |
| `PROTOCOL_VERSION` | `1` |
| 默认组播组 / 端口 | `239.255.42.99:8790` |
| Nearby `serviceId` | 由宿主指定，例如 `dev.kiora.cluster` |
| Nearby Strategy | `P2P_CLUSTER`（多设备星型/网状集群，区别于 `P2P_POINT_TO_POINT`） |
| 默认 lease | 60 s，心跳 15 s |
| 默认帧上限 | LAN 16 KB / Nearby 24 KB（分片前） |

## Beacon（广播，非帧）

由 `Advertiser` 周期性发出，JSON，目标 < 1 KB：

```json
{
  "v": 1,
  "clusterId": "living-room-cluster",
  "deviceId": "car_headunit_01",
  "deviceType": "CAR_HEADUNIT",
  "cardVersion": 3,
  "cardDigest": "sha256:...",
  "transports": [
    { "kind": "LAN_TCP", "host": "192.168.1.23", "port": 8791 },
    { "kind": "NEARBY", "endpointName": "kiora:car_headunit_01" }
  ],
  "skillTags": ["ocr", "vision"],
  "dataPolicy": "CLUSTER_OK",
  "protocolVersions": [1],
  "ttlMillis": 60000,
  "publishedAt": 1730000000000
}
```

`publishedAt` 用于过期判断；`cardDigest` 由宿主在卡片变更时计算，本库提供 `AgentCard.digest()` 辅助函数（SHA-256 over 规范化 JSON）。

## 帧类型

| type | 方向 | body 主要字段 | 说明 |
| --- | --- | --- | --- |
| `HELLO` | 发现方 → 广播方 | `nonce`, `protocolVersions`, `cipherSuites`, `proof` | 发起握手 |
| `HELLO_ACK` | 反向 | `nonce`, `peerNonce`, `proof` | 双向 nonce 绑定 |
| `CARD_REQ` | 任意 | `cardVersion` | 请求完整 Agent Card |
| `CARD_RES` | 任意 | `card` (JsonObject), `cardDigest` | 卡片，可能分片 |
| `NEGOTIATE` | 任意 | `proposal` | 协商提议 |
| `NEGOTIATE_ACK` | 任意 | `agreed` | 双方确认后的能力 |
| `REJECT` | 任意 | `reason`, `code` | 拒绝握手/任务 |
| `READY` | 任意 | `leaseMillis`, `agreed` | 会话可用 |
| `HEARTBEAT` | 任意 | `load`, `batteryPct`, `at` | 续租 + 负载上报 |
| `BYE` | 任意 | `reason` | 主动退群 |
| `TASK_ASSIGN` | 调度方 → 执行方 | `task`, `requirement` | 分派 |
| `TASK_ACCEPT` | 反向 | `taskId`, `startedAt` | 已接收 |
| `TASK_PROGRESS` | 反向 | `taskId`, `progress`, `message` | 可选进度 |
| `TASK_RESULT` | 反向 | `result` | 终态结果 |
| `TASK_ERROR` | 反向 | `taskId`, `code`, `message` | 执行失败 |
| `TASK_CANCEL` | 任意 | `taskId`, `reason` | 取消传播 |

`nonce` 是每个 HELLO 一次性随机串；`session` 在 HELLO 时由发起方生成，之后所有帧都带同一 `session`。`to` 为空表示广播给当前链路的所有会话（目前只用于 BYE）。

## 握手时序

```
A(发现方)                              B(广播方)
   |  <---- Beacon(cardDigest,v3) ------  |
   |  ---- HELLO(nonceA) ------------->   | 校验 clusterId / PIN / nonce 新鲜
   |  <--- HELLO_ACK(nonceA,nonceB) ----- |
   |  ---- CARD_REQ ------------------>   |
   |  <--- CARD_RES(card,digest) -------  | 可能分片
   |  校验 digest，写入 PeerRegistry      |
   |  ---- NEGOTIATE(proposal) -------->  |
   |  <--- NEGOTIATE_ACK(agreed) -------  | 求交集，取更严格策略
   |  ---- READY(lease) -------------->   |
   |  <--- READY(lease) ----------------  |
   |  ==== READY，可收发 TASK_*  =======  |
   |  ---- HEARTBEAT ---------------->    | 续租
   |  ---- TASK_ASSIGN --------------->   |
   |  <--- TASK_ACCEPT -----------------  |
   |  <--- TASK_PROGRESS (可选) --------  |
   |  <--- TASK_RESULT -----------------  |
```

任一步失败发 `REJECT`，会话进入 `CLOSED`，Peer 状态回退到 `DISCOVERED`，可重新发起握手（带退避）。

## 协商规则（`CapabilityNegotiator`）

| 维度 | 规则 |
| --- | --- |
| 协议版本 | 双方 `protocolVersions` 交集中的最大值 |
| 加密套件 | 交集优先 `NONE` 之外的项；无交集则拒绝 |
| MIME | `inputModes` / `outputModes` 各自取交集，空则拒绝 |
| skills | 按 `skillId` 取交集，且 skill 的 inputModes 覆盖需求 |
| 数据策略 | 取更严格者：`LOCAL_ONLY < CLUSTER_OK < CLOUD_OK` |
| 帧上限 | `min(local.maxFrameBytes, remote.maxFrameBytes)` |
| 并发任务 | `min(local.maxParallelTasks, remote.maxParallelTasks)` |
| lease / 心跳 | `min(提议值, 本地上限)` |
| 电量 | 若 `requirePowerWhenLow = true` 且对端 `batteryPct < 20` 且未充电，不参与选点 |

协商结果 `AgreedCapabilities` 与 `sessionId` 绑定，任务分派时随 `TASK_ASSIGN` 一起下发，执行方可据此拒绝越界请求。

## 任务对象

```json
{
  "taskId": "t_9f...",
  "contextId": "ctx_...",
  "skillId": "document-ocr",
  "parts": [
    { "kind": "TEXT", "text": "识别这张票据" },
    { "kind": "FILE_REF", "name": "bill.jpg", "mime": "image/jpeg",
      "uri": "content://...", "sizeBytes": 204800, "sha256": "..." }
  ],
  "requirement": { "skillId": "document-ocr", "inputModes": ["image/jpeg"],
                   "dataPolicy": "CLUSTER_OK", "timeoutMillis": 30000 },
  "createdAt": 1730000000000
}
```

`TaskPart` 支持 `TEXT / DATA(JsonObject) / FILE_INLINE(base64) / FILE_REF`。大文件建议走 `FILE_REF` + 宿主授权的文件 ID，避免把 10 MiB 内联进集群帧；若确实内联，走分片，并遵守 Kiora A2A 附件的 10 MiB 上限约定。

`TaskResult.state` 对齐 A2A TaskState：`SUBMITTED / WORKING / COMPLETED / FAILED / CANCELED / INPUT_REQUIRED / AUTH_REQUIRED`。`artifacts` 是 `TaskArtifact(name, mime, parts)` 列表；`usage` 可携带模型 token / 推理耗时，供宿主统计。

## 选点（`ClusterRouter`）

默认 `BalancedSelectionPolicy` 打分：

```
score = 40*(1 - normalizedLoad)
      + 20*(latencyScore)
      + 15*(batteryScore)
      + 15*(skillAffinity)      // skill tags 与需求标签重合度
      + 10*(transportBonus)     // LAN_TCP > NEARBY > CUSTOM
      - 1000 若任一硬条件不满足
```

硬条件：会话 `READY`、lease 未过期、声明了目标 skill、MIME 覆盖、数据策略不宽松于需求、未超过 `maxParallelTasks`。若没有满足条件的 Peer，`dispatch` 直接返回 `FAILED(reason=NO_CAPABLE_PEER)`，不阻塞等待。

## 版本演进

`ClusterFrame.v` 与 Beacon 的 `v` 独立递增；`HELLO.protocolVersions` 用于向后兼容。新增字段一律加到 `body`，不改动顶层帧结构，旧节点通过 `ignoreUnknownKeys = true` 忽略。
