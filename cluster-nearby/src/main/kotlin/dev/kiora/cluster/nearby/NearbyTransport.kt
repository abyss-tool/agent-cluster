package dev.kiora.cluster.nearby

import android.content.Context
import com.google.android.gms.nearby.Nearby
import com.google.android.gms.nearby.connection.*
import dev.kiora.cluster.model.*
import dev.kiora.cluster.transport.*
import dev.kiora.cluster.wire.*
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.serialization.json.*
import java.util.concurrent.ConcurrentHashMap

/**
 * Nearby Connections 适配器（P2P_CLUSTER）。
 *
 * 发现阶段只能拿到 endpointId / endpointName，拿不到完整 deviceId；
 * 因此连接建立后先互发一次 Beacon JSON，再由 ClusterNode 发起 HELLO。
 * 上层 ChunkedFrames 已按 24 KB 分片，单帧 BYTES 不会触碰 Nearby 的 32 KB 上限。
 *
 * 宿主负责：运行时权限、蓝牙/Wi-Fi 开关、连接确认 UI、WakeLock/前台服务策略。
 */
class NearbyTransport(
    context: Context,
    private val serviceId: String = "dev.kiora.cluster",
    private val strategy: Strategy = Strategy.P2P_CLUSTER,
    override val maxFrameBytes: Int = 24 * 1024,
    /** 向已连接端点重发 Beacon 的周期；0 表示不重发。 */
    private val beaconIntervalMillis: Long = 5_000,
) : ClusterTransport {

    override val kind: TransportKind = TransportKind.NEARBY

    private val client: ConnectionsClient = Nearby.getConnectionsClient(context.applicationContext)
    private val connected = ConcurrentHashMap.newKeySet<String>()
    private val endpointToDevice = ConcurrentHashMap<String, String>()
    private val discovered = ConcurrentHashMap<String, String>()

    @Volatile private var currentBeacon: Beacon? = null
    @Volatile private var localId: String = ""
    private var sink: FrameSink? = null
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    /** 宿主可在此接 PIN 可视比对；参数为 (endpointId, authenticationToken)。 */
    var onAuthenticationToken: ((String, String) -> Unit)? = null

    private val endpointName: String
        get() = "kiora:" + localId.take(8)

    override fun localHint(): TransportHint =
        TransportHint(kind = TransportKind.NEARBY, endpointName = endpointName)

    override suspend fun start(localCard: AgentCard, beacon: Beacon, sink: FrameSink) {
        localId = localCard.device.deviceId
        this.sink = sink
        // 重新填 hint：构造 ClusterNode 时 localId 尚未注入，这里补全
        currentBeacon = beacon.copy(transports = listOf(localHint()))

        val advertisingOptions = AdvertisingOptions.Builder().setStrategy(strategy).build()
        val discoveryOptions = DiscoveryOptions.Builder().setStrategy(strategy).build()

        client.startAdvertising(endpointName, serviceId, connectionLifecycle, advertisingOptions)
            .addOnFailureListener { sink.onPeerGone(localId, "startAdvertising: ${it.message}") }
        client.startDiscovery(serviceId, endpointDiscovery, discoveryOptions)
            .addOnFailureListener { sink.onPeerGone(localId, "startDiscovery: ${it.message}") }
        // Beacon 只在连接成功那一刻发一次的话，丢一次对端就永远发现不了本端；
        // 这里按固定周期向所有已连接端点重发（Beacon 很小，且 publishedAt 会刷新防过期）。
        scope.launch {
            while (isActive) {
                delay(beaconIntervalMillis)
                if (currentBeacon != null) connected.forEach { runCatching { sendBeacon(it) } }
            }
        }
    }

    override suspend fun updateBeacon(beacon: Beacon) {
        currentBeacon = beacon.copy(transports = listOf(localHint()))
        connected.forEach { sendBeacon(it) }
    }

    override suspend fun connect(handle: PeerHandle): Boolean {
        val endpointId = handle.address
        if (endpointId.isBlank()) return false
        if (connected.contains(endpointId)) return true
        client.requestConnection(endpointName, endpointId, connectionLifecycle)
            .addOnFailureListener {
                sink?.onPeerGone(handle.deviceId, "requestConnection: ${it.message}")
            }
        return true
    }

    override suspend fun send(handle: PeerHandle, frame: ClusterFrame): SendResult {
        val endpointId = handle.address.ifBlank {
            endpointToDevice.entries.firstOrNull { it.value == handle.deviceId }?.key.orEmpty()
        }
        if (endpointId.isBlank()) return SendResult.Failed("no nearby endpoint for ${handle.deviceId}")
        val bytes = clusterJson.encodeToString(frame).toByteArray(Charsets.UTF_8)
        return runCatching {
            client.sendPayload(endpointId, Payload.fromBytes(bytes))
                .addOnFailureListener {
                    sink?.onPeerGone(handle.deviceId, "sendPayload: ${it.message}")
                }
            SendResult.Ok
        }.getOrElse {
            SendResult.Failed(it.message ?: "sendPayload failed", recoverable = true)
        }
    }

    override fun stop() {
        scope.cancel()
        client.stopAdvertising()
        client.stopDiscovery()
        connected.forEach { runCatching { client.disconnectFromEndpoint(it) } }
        client.stopAllEndpoints()
        connected.clear()
        discovered.clear()
        endpointToDevice.clear()
    }

    // ---------------- 发现与连接 ----------------

    private val endpointDiscovery = object : EndpointDiscoveryCallback() {
        override fun onEndpointFound(endpointId: String, info: DiscoveredEndpointInfo) {
            discovered[endpointId] = info.endpointName
            client.requestConnection(endpointName, endpointId, connectionLifecycle)
                .addOnFailureListener {
                    sink?.onPeerGone(endpointId, "requestConnection: ${it.message}")
                }
        }

        override fun onEndpointLost(endpointId: String) {
            discovered.remove(endpointId)
            connected.remove(endpointId)
            sink?.onPeerGone(endpointToDevice[endpointId] ?: endpointId, "endpoint lost")
        }
    }

    private val connectionLifecycle = object : ConnectionLifecycleCallback() {
        override fun onConnectionInitiated(endpointId: String, info: ConnectionInfo) {
            onAuthenticationToken?.invoke(endpointId, info.authenticationToken)
            // 演示默认自动接受；生产环境应在 TrustPolicy / 用户确认后再 acceptConnection
            client.acceptConnection(endpointId, payloadCallback)
                .addOnFailureListener {
                    sink?.onPeerGone(endpointId, "acceptConnection: ${it.message}")
                }
        }

        override fun onConnectionResult(endpointId: String, result: ConnectionResolution) {
            if (result.status.statusCode == ConnectionsStatusCodes.STATUS_OK) {
                connected.add(endpointId)
                sendBeacon(endpointId)
            } else {
                connected.remove(endpointId)
                sink?.onPeerGone(endpointId, "connection rejected: ${result.status.statusCode}")
            }
        }

        override fun onDisconnected(endpointId: String) {
            connected.remove(endpointId)
            sink?.onPeerGone(endpointToDevice[endpointId] ?: endpointId, "disconnected")
        }
    }

    private val payloadCallback = object : PayloadCallback() {
        override fun onPayloadReceived(endpointId: String, payload: Payload) {
            if (payload.type != Payload.Type.BYTES) return
            val bytes = payload.asBytes() ?: return
            val text = String(bytes, Charsets.UTF_8)
            val obj = runCatching { clusterJson.parseToJsonElement(text).jsonObject }
                .getOrNull() ?: return

            when {
                "cardDigest" in obj -> {
                    val beacon = runCatching { clusterJson.decodeFromJsonElement<Beacon>(obj) }
                        .getOrNull() ?: return
                    endpointToDevice[endpointId] = beacon.deviceId
                    sink?.onBeacon(
                        beacon,
                        PeerHandle(beacon.deviceId, TransportKind.NEARBY, endpointId),
                    )
                }
                "type" in obj -> {
                    val frame = runCatching { clusterJson.decodeFromJsonElement<ClusterFrame>(obj) }
                        .getOrNull() ?: return
                    endpointToDevice[endpointId] = frame.from
                    sink?.onFrame(
                        PeerHandle(frame.from, TransportKind.NEARBY, endpointId),
                        frame,
                    )
                }
            }
        }

        override fun onPayloadTransferUpdate(endpointId: String, update: PayloadTransferUpdate) {
            // 分片由上层处理，这里只保留回调占位
        }
    }

    private fun sendBeacon(endpointId: String) {
        val beacon = currentBeacon ?: return
        val json = clusterJson.encodeToString(beacon.copy(publishedAt = nowMillis()))
        client.sendPayload(endpointId, Payload.fromBytes(json.toByteArray(Charsets.UTF_8)))
    }
}
