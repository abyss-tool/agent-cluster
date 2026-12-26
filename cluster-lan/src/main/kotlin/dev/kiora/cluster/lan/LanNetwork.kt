package dev.kiora.cluster.lan

import dev.kiora.cluster.model.TransportKind
import dev.kiora.cluster.transport.PeerHandle
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.Socket

internal object LanNetwork {

    /** 取一个可被同网段设备访问的 IPv4，避免拿到 127.0.0.1 / link-local。 */
    fun localIpv4(): String {
        val result = mutableListOf<String>()
        val interfaces = NetworkInterface.getNetworkInterfaces()
        while (interfaces.hasMoreElements()) {
            val nif = interfaces.nextElement()
            if (!nif.isUp || nif.isLoopback || nif.isVirtual) continue
            val addresses = nif.inetAddresses
            while (addresses.hasMoreElements()) {
                val addr: InetAddress = addresses.nextElement()
                if (addr !is Inet4Address) continue
                val host = addr.hostAddress ?: continue
                if (host.startsWith("127.") || host.startsWith("169.254.")) continue
                result.add(host)
            }
        }
        return result.firstOrNull() ?: "0.0.0.0"
    }

    fun parseAddress(address: String, defaultPort: Int): Pair<String, Int> {
        val lastColon = address.lastIndexOf(':')
        if (lastColon < 0) return address to defaultPort
        val host = address.substring(0, lastColon).removePrefix("[").removeSuffix("]")
        val port = address.substring(lastColon + 1).toIntOrNull() ?: defaultPort
        return host to port
    }

    fun openSocket(host: String, port: Int, timeoutMillis: Int = 3_000): Socket =
        Socket().also { it.connect(InetSocketAddress(host, port), timeoutMillis) }

    fun handleFor(deviceId: String, host: String, port: Int): PeerHandle =
        PeerHandle(deviceId, TransportKind.LAN_TCP, "$host:$port")
}
