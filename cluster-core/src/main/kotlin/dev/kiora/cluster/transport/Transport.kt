package dev.kiora.cluster.transport

import dev.kiora.cluster.model.AgentCard
import dev.kiora.cluster.model.TransportHint
import dev.kiora.cluster.model.TransportKind
import dev.kiora.cluster.wire.Beacon
import dev.kiora.cluster.wire.ClusterFrame

data class PeerHandle(
    val deviceId: String,
    val kind: TransportKind,
    /** LAN: "host:port"；Nearby: endpointId；自定义传输自行约定。 */
    val address: String,
)

sealed class SendResult {
    object Ok : SendResult()
    data class Failed(val reason: String, val recoverable: Boolean = false) : SendResult()
}

/** 传输层把发现到的 Beacon / 收到的帧 / 断连事件交给 ClusterNode。 */
interface FrameSink {
    fun onBeacon(beacon: Beacon, handle: PeerHandle)
    fun onFrame(handle: PeerHandle, frame: ClusterFrame)
    fun onPeerGone(deviceId: String, reason: String)
}

/**
 * 可插拔传输。实现方负责：广播 Beacon、把远端 Beacon 交给 sink、
 * 连接与断连、把 ClusterFrame 可靠地送到对端（分片由上层 ChunkedFrames 完成）。
 */
interface ClusterTransport {
    val kind: TransportKind
    /** 单片上限；Nearby 建议 24 KB，LAN 建议 16 KB。 */
    val maxFrameBytes: Int

    fun localHint(): TransportHint

    suspend fun start(localCard: AgentCard, beacon: Beacon, sink: FrameSink)

    /** 卡片变更后更新广播内容（递增 cardVersion）。 */
    suspend fun updateBeacon(beacon: Beacon)

    suspend fun connect(handle: PeerHandle): Boolean

    suspend fun send(handle: PeerHandle, frame: ClusterFrame): SendResult

    fun stop()
}
