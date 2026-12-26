package dev.kiora.cluster.lan

import dev.kiora.cluster.model.AgentCard

import dev.kiora.cluster.model.ClusterExtension
import dev.kiora.cluster.model.DeviceProfile
import dev.kiora.cluster.model.DeviceType
import dev.kiora.cluster.model.TransportKind
import dev.kiora.cluster.transport.FrameSink
import dev.kiora.cluster.transport.PeerHandle
import dev.kiora.cluster.wire.Beacon
import dev.kiora.cluster.wire.ClusterFrame
import dev.kiora.cluster.wire.FrameType
import dev.kiora.cluster.wire.clusterJson
import dev.kiora.cluster.wire.frame
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.ServerSocket
import java.net.Socket
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class LanTransportTest {

    @Test
    fun `parseAddress handles host-port, ipv6 brackets and bare host`() {
        assertEquals("192.168.1.9" to 8791, LanNetwork.parseAddress("192.168.1.9:8791", 1))
        assertEquals("fe80::1" to 7000, LanNetwork.parseAddress("[fe80::1]:7000", 1))
        assertEquals("10.0.0.5" to 8791, LanNetwork.parseAddress("10.0.0.5", 8791))
    }

    @Test
    fun `a raw TCP peer exchanges newline-delimited JSON frames with the transport`() = runBlocking {
        // 各取一个空闲端口：UDP 组播端口与 TCP 监听端口互不相关（两个参数都显式传入）
        val udpPort = ServerSocket(0).use { it.localPort }
        val tcpPort = ServerSocket(0).use { it.localPort }
        val transport = LanTransport(port = udpPort, tcpPort = tcpPort, beaconIntervalMillis = 60_000)

        val card = AgentCard(
            name = "lan-node",
            version = "0.1.0",
            device = DeviceProfile("lan_host", DeviceType.SERVER),
            cluster = ClusterExtension(clusterId = "lan-test"),
        )
        val received = CompletableDeferred<ClusterFrame>()
        val sink = object : FrameSink {
            override fun onBeacon(beacon: Beacon, handle: PeerHandle) = Unit
            override fun onFrame(handle: PeerHandle, incoming: ClusterFrame) {
                if (!received.isCompleted) received.complete(incoming)
            }

            override fun onPeerGone(deviceId: String, reason: String) = Unit
        }
        transport.start(card, Beacon.fromCard(card, listOf(transport.localHint())), sink)
        try {
            Socket("127.0.0.1", tcpPort).use { client ->
                client.soTimeout = 5_000
                val reader = BufferedReader(InputStreamReader(client.getInputStream(), Charsets.UTF_8))
                val writer = client.getOutputStream().bufferedWriter(Charsets.UTF_8)
                val hello = frame("s_raw", "raw_peer", FrameType.HELLO, to = "lan_host")
                writer.write(clusterJson.encodeToString(hello))
                writer.newLine()
                writer.flush()

                val got = withTimeout(5_000) { received.await() }
                assertEquals("raw_peer", got.from)
                assertEquals(FrameType.HELLO, got.type)

                // 传输层按 readLoop 登记的链路回写，不需要再 connect()
                val result = transport.send(PeerHandle("raw_peer", TransportKind.LAN_TCP, "127.0.0.1:$tcpPort"), frame("s_raw", "lan_host", FrameType.HELLO_ACK, to = "raw_peer"))
                assertTrue(result is dev.kiora.cluster.transport.SendResult.Ok, "$result")
                val line = reader.readLine()
                val echoed = clusterJson.decodeFromString<ClusterFrame>(line!!)
                assertEquals(FrameType.HELLO_ACK, echoed.type)
                assertEquals("lan_host", echoed.from)
            }
        } finally {
            transport.stop()
        }
    }
}
