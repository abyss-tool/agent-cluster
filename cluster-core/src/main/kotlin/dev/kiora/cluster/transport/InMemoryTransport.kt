package dev.kiora.cluster.transport

import dev.kiora.cluster.model.*
import dev.kiora.cluster.wire.Beacon
import dev.kiora.cluster.wire.ClusterFrame
import java.util.concurrent.ConcurrentHashMap

/**
 * 单进程总线：用于 sample 与单元测试，不产生任何网络流量。
 * 同一个 bus 实例上的多个 InMemoryTransport 视为同一张「局域网」。
 */
class InMemoryBus {
    private data class Member(
        val deviceId: String,
        val handle: PeerHandle,
        var beacon: Beacon,
        val sink: FrameSink,
    )

    private val members = ConcurrentHashMap<String, Member>()

    fun register(deviceId: String, handle: PeerHandle, beacon: Beacon, sink: FrameSink) {
        members[deviceId] = Member(deviceId, handle, beacon, sink)
        // 新成员先看到已有设备，已有设备再看到新成员
        members.values.filter { it.deviceId != deviceId }.forEach {
            sink.onBeacon(it.beacon, it.handle)
            it.sink.onBeacon(beacon, handle)
        }
    }

    fun updateBeacon(deviceId: String, beacon: Beacon) {
        members[deviceId]?.beacon = beacon
        members.values.filter { it.deviceId != deviceId }.forEach {
            it.sink.onBeacon(beacon, PeerHandle(deviceId, TransportKind.CUSTOM, deviceId))
        }
    }

    fun deliver(toDeviceId: String, frame: ClusterFrame) {
        members[toDeviceId]?.sink?.onFrame(
            PeerHandle(frame.from, TransportKind.CUSTOM, frame.from),
            frame,
        )
    }

    fun contains(deviceId: String): Boolean = members.containsKey(deviceId)

    fun unregister(deviceId: String) {
        members.remove(deviceId)
        members.values.forEach { it.sink.onPeerGone(deviceId, "unregistered") }
    }
}

class InMemoryTransport(
    private val bus: InMemoryBus,
    override val maxFrameBytes: Int = 16 * 1024,
) : ClusterTransport {

    override val kind: TransportKind = TransportKind.CUSTOM

    private var deviceId: String = ""
    private var beacon: Beacon? = null
    private var sink: FrameSink? = null

    override fun localHint(): TransportHint =
        TransportHint(kind = TransportKind.CUSTOM, endpointName = deviceId)

    override suspend fun start(localCard: AgentCard, beacon: Beacon, sink: FrameSink) {
        this.deviceId = localCard.device.deviceId
        this.beacon = beacon
        this.sink = sink
        bus.register(deviceId, PeerHandle(deviceId, kind, deviceId), beacon, sink)
    }

    override suspend fun updateBeacon(beacon: Beacon) {
        this.beacon = beacon
        bus.updateBeacon(deviceId, beacon)
    }

    override suspend fun connect(handle: PeerHandle): Boolean = bus.contains(handle.deviceId)

    override suspend fun send(handle: PeerHandle, frame: ClusterFrame): SendResult {
        if (!bus.contains(handle.deviceId)) {
            return SendResult.Failed("peer not in bus: ${handle.deviceId}", recoverable = false)
        }
        bus.deliver(handle.deviceId, frame)
        return SendResult.Ok
    }

    override fun stop() {
        if (deviceId.isNotEmpty()) bus.unregister(deviceId)
    }
}
