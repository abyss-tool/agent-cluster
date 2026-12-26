package dev.kiora.cluster.lan

import dev.kiora.cluster.model.*
import dev.kiora.cluster.transport.*
import dev.kiora.cluster.wire.*
import kotlinx.coroutines.*
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import java.io.BufferedWriter
import java.net.*
import java.util.concurrent.ConcurrentHashMap

/**
 * 局域网传输：UDP 组播发 Beacon，TCP 长连接传 newline-delimited JSON 帧。
 * 纯 JVM，不依赖 Android；Android 宿主若要收组播，需自行持有 WifiManager.MulticastLock。
 */
class LanTransport(
    private val port: Int = 8790,
    private val multicastGroup: String = "239.255.42.99",
    private val tcpPort: Int = port + 1,
    private val beaconIntervalMillis: Long = 5_000,
    override val maxFrameBytes: Int = 16 * 1024,
) : ClusterTransport {

    override val kind: TransportKind = TransportKind.LAN_TCP

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val groupAddress: InetAddress = InetAddress.getByName(multicastGroup)
    private val links = ConcurrentHashMap<String, Link>()

    @Volatile private var currentBeacon: Beacon? = null
    @Volatile private var localId: String = ""
    private var sink: FrameSink? = null
    private var udp: MulticastSocket? = null
    private var server: ServerSocket? = null

    override fun localHint(): TransportHint = TransportHint(
        kind = kind,
        host = LanNetwork.localIpv4(),
        port = tcpPort,
    )

    @Suppress("DEPRECATION")
    override suspend fun start(localCard: AgentCard, beacon: Beacon, sink: FrameSink) {
        localId = localCard.device.deviceId
        currentBeacon = beacon
        this.sink = sink

        // 组播是「锦上添花」：沙箱 / 部分容器 / 无默认路由的环境 joinGroup 会失败，
        // 此时降级为仅 TCP 直连（PeerHandle.address 仍可用），不让整个传输起不来。
        val udpSocket = runCatching { MulticastSocket(port).also { it.joinGroup(groupAddress) } }
            .onFailure {
                sink.onPeerGone(localId, "multicast unavailable (TCP-only fallback): ${it.message}")
            }
            .getOrNull()
        val tcpServer = ServerSocket(tcpPort)
        udp = udpSocket
        server = tcpServer

        if (udpSocket != null) {
            scope.launch { advertiseLoop(udpSocket) }
            scope.launch { receiveLoop(udpSocket, sink) }
        }
        scope.launch { acceptLoop(tcpServer, sink) }
    }

    /** UDP 组播发现是否可用（false = 已降级为 TCP 直连）。 */
    val multicastEnabled: Boolean get() = udp != null

    override suspend fun updateBeacon(beacon: Beacon) {
        currentBeacon = beacon
    }

    override suspend fun connect(handle: PeerHandle): Boolean {
        if (links.containsKey(handle.deviceId)) return true
        return establish(handle) != null
    }

    override suspend fun send(handle: PeerHandle, frame: ClusterFrame): SendResult =
        withContext(Dispatchers.IO) {
            val link = links[handle.deviceId] ?: establish(handle)
                ?: return@withContext SendResult.Failed("cannot connect to ${handle.address}")
            val line = clusterJson.encodeToString(frame)
            runCatching { link.write(line) }.fold(
                onSuccess = { SendResult.Ok },
                onFailure = { SendResult.Failed(it.message ?: "write failed", recoverable = true) },
            )
        }

    override fun stop() {
        runCatching { udp?.close() }
        runCatching { server?.close() }
        links.values.forEach { it.close() }
        links.clear()
        scope.cancel()
    }

    // ---------------- UDP Beacon ----------------

    private suspend fun advertiseLoop(socket: MulticastSocket) {
        while (scope.isActive) {
            val beacon = currentBeacon ?: break
            val json = clusterJson.encodeToString(beacon.copy(publishedAt = nowMillis()))
            val bytes = json.toByteArray(Charsets.UTF_8)
            runCatching { socket.send(DatagramPacket(bytes, bytes.size, groupAddress, port)) }
            delay(beaconIntervalMillis)
        }
    }

    private fun receiveLoop(socket: MulticastSocket, sink: FrameSink) {
        val buffer = ByteArray(2048)
        while (scope.isActive) {
            try {
                val packet = DatagramPacket(buffer, buffer.size)
                socket.receive(packet)
                val text = String(packet.data, packet.offset, packet.length, Charsets.UTF_8)
                val beacon = runCatching { clusterJson.decodeFromString<Beacon>(text) }
                    .getOrNull() ?: continue
                if (beacon.deviceId == localId || beacon.isExpired()) continue

                val hint = beacon.transports.firstOrNull {
                    it.kind == TransportKind.LAN_TCP && it.host != null && it.port != null
                }
                val address = if (hint != null) {
                    "${hint.host}:${hint.port}"
                } else {
                    "${packet.address?.hostAddress ?: "0.0.0.0"}:$tcpPort"
                }
                sink.onBeacon(beacon, PeerHandle(beacon.deviceId, kind, address))
            } catch (_: Exception) {
                if (!scope.isActive) break
                // 坏包 / socket 关闭：忽略并继续
            }
        }
    }

    // ---------------- TCP JSONL ----------------

    private fun acceptLoop(serverSocket: ServerSocket, sink: FrameSink) {
        while (scope.isActive) {
            val socket = runCatching { serverSocket.accept() }.getOrNull() ?: break
            val link = Link(socket)
            scope.launch { readLoop(socket, link, sink) }
        }
    }

    private fun readLoop(socket: Socket, link: Link, sink: FrameSink) {
        val host = socket.inetAddress?.hostAddress ?: "0.0.0.0"
        try {
            socket.getInputStream().bufferedReader(Charsets.UTF_8).forEachLine { line ->
                if (line.isBlank()) return@forEachLine
                val f = runCatching { clusterJson.decodeFromString<ClusterFrame>(line) }
                    .getOrNull() ?: return@forEachLine
                links.putIfAbsent(f.from, link)
                sink.onFrame(PeerHandle(f.from, kind, "$host:$tcpPort"), f)
            }
        } catch (_: Exception) {
            // 连接关闭
        } finally {
            link.close()
            links.entries.firstOrNull { it.value === link }?.let { links.remove(it.key, it.value) }
        }
    }

    private suspend fun establish(handle: PeerHandle): Link? = withContext(Dispatchers.IO) {
        val (host, targetPort) = LanNetwork.parseAddress(handle.address, tcpPort)
        val socket = runCatching { LanNetwork.openSocket(host, targetPort) }
            .getOrNull() ?: return@withContext null
        val link = Link(socket)
        val existing = links.putIfAbsent(handle.deviceId, link)
        if (existing != null) {
            link.close()
            return@withContext existing
        }
        sink?.let { snk -> scope.launch { readLoop(socket, link, snk) } }
        link
    }

    private class Link(private val socket: Socket) {
        private val writer: BufferedWriter = socket.getOutputStream().bufferedWriter(Charsets.UTF_8)

        @Synchronized
        fun write(line: String) {
            writer.write(line)
            writer.newLine()
            writer.flush()
        }

        fun close() {
            runCatching { socket.close() }
        }
    }
}
