# Nearby Connections 适配器

## 宿主需要做的事

`cluster-nearby` 只负责把 Nearby 的发现/连接/载荷映射成 `ClusterTransport`，**不申请权限、不弹授权 UI、不检查无线开关**。宿主在调用 `node.start()` 前要自行完成：

1. 运行时权限（按 targetSdk 区分）：
   - Android 13 (33)+：`NEARBY_WIFI`、`BLUETOOTH_SCAN`、`BLUETOOTH_ADVERTISE`、`BLUETOOTH_CONNECT`
   - Android 12 (31~32)：`BLUETOOTH_SCAN/ADVERTISE/CONNECT`、`ACCESS_FINE_LOCATION`
   - Android 11 及以下：`ACCESS_FINE_LOCATION`
2. 确认蓝牙 / Wi-Fi 已开启。新版 GMS 不再自动打开无线开关，权限过了但开关关着会表现为「一直搜不到设备」，要把「权限缺失」和「开关关闭」分成两个 UI 状态。
3. 连接确认：`ConnectionInfo.authenticationToken` 建议交给用户做可视比对（PIN），并把它接到 `PinTrustPolicy`；自动 `acceptConnection` 只适合可信演示环境。
4. `onDisconnected` 必须触发 `BYE` / Peer 失效，否则租约到期前路由还会把任务派给已掉线设备。

## 参数

| 项 | 值 |
| --- | --- |
| Strategy | `Strategy.P2P_CLUSTER`：允许多台设备互相发现并组成集群，而不是 1:1 |
| serviceId | 同一集群内所有设备必须一致，通常用应用包名或 `dev.kiora.cluster` |
| endpointName | `kiora:<deviceId 前 8 位>`，Nearby 对名称长度有限制，完整 ID 放在 HELLO/CARD 里 |
| 载荷 | 控制帧用 `Payload.fromBytes`（BYTES 上限约 32 KB），超过 24 KB 走 `ChunkedFrames.split()` |
| 大文件 | 当前适配器只用 BYTES；`Payload.fromFile` / 流式载荷留给后续版本，文件类任务建议先走 `FILE_REF` |

## 与 LAN 共存

一个节点可以同时挂多个 `ClusterTransport`（`CompositeTransport`），例如车机同时开 LAN 和 Nearby：

- 发现层按 `transport.kind` 去重 `deviceId`，同一设备优先选延迟更低的链路；
- `PeerRegistry` 里一个 `deviceId` 可以有多条 `PeerHandle`，路由按 `transportBonus` 选；
- 双链路收到同一 `nonce` 的 HELLO 时以先到者为准，后到者丢弃。

`CompositeTransport` 的实现留作扩展点：`ClusterNode` 的构造参数是 `List<ClusterTransport>`（当前版本先支持单个，见 `ClusterNode` 注释），你也可以在宿主层起两个 `ClusterNode` 并共享 `PeerRegistry`。

## 已知限制

- 未编译验证；GMS 版本差异可能导致 `AdvertisingOptions.Builder` / `DiscoveryOptions.Builder` 的方法名需要微调。
- Nearby 的连接建立需要双方都接受，本适配器默认自动接受；生产环境要接 `TrustPolicy` 后再决定。
- 后台/灭屏下的发现行为受系统限制，长连接保活请以宿主前台服务策略为准。
- 分片丢失不重传，任务层超时重试；弱链路下建议把 `timeoutMillis` 调大。
