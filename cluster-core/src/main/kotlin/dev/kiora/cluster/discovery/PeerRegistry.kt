package dev.kiora.cluster.discovery

import dev.kiora.cluster.model.*
import dev.kiora.cluster.transport.PeerHandle
import dev.kiora.cluster.wire.Beacon
import dev.kiora.cluster.wire.nowMillis
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

enum class SessionState { DISCOVERED, CARD_RECEIVED, NEGOTIATING, READY, CLOSED }

data class PeerState(
    val deviceId: String,
    val handle: PeerHandle,
    val beacon: Beacon,
    val state: SessionState = SessionState.DISCOVERED,
    val card: AgentCard? = null,
    val sessionId: String? = null,
    /** 本端为发起方时自己生成的 nonce。 */
    val nonce: String? = null,
    val peerNonce: String? = null,
    val agreed: AgreedCapabilities? = null,
    /** 当前会话建立时本端的卡片摘要：用于判断迟到的 HELLO 是否对应一次真实的卡片变更。 */
    val sessionLocalDigest: String? = null,
    val leaseUntil: Long = 0L,
    val lastSeen: Long = nowMillis(),
    val latencyMillis: Long = 0L,
    val load: Float = 0f,
    val inFlightTasks: Int = 0,
    val static: Boolean = false,
)

data class ClusterSnapshot(
    val peers: List<PeerState> = emptyList(),
    val updatedAt: Long = nowMillis(),
)

/** 单进程成员表。所有写操作串行化；对外的 StateFlow 只读。 */
class PeerRegistry(private val nonceWindowMillis: Long = 5 * 60_000) {

    private val mutex = Mutex()
    private val _snapshot = MutableStateFlow(ClusterSnapshot())
    val snapshot: StateFlow<ClusterSnapshot> = _snapshot.asStateFlow()
    private val seenNonces = HashMap<String, Long>()

    /** 返回 true 表示新设备或卡片/链路有变化，需要重新握手。 */
    suspend fun onBeacon(beacon: Beacon, handle: PeerHandle): Boolean = mutex.withLock {
        if (beacon.isExpired()) return@withLock false
        val current = _snapshot.value.peers
        val existing = current.firstOrNull { it.deviceId == beacon.deviceId }
        val changed = existing == null ||
            existing.beacon.cardVersion != beacon.cardVersion ||
            existing.beacon.cardDigest != beacon.cardDigest ||
            existing.handle.address != handle.address ||
            existing.state == SessionState.CLOSED

        val list = current.toMutableList()
        val idx = list.indexOfFirst { it.deviceId == beacon.deviceId }
        val next = if (idx >= 0) {
            list[idx].copy(
                handle = handle,
                beacon = beacon,
                lastSeen = nowMillis(),
                state = if (changed) SessionState.DISCOVERED else list[idx].state,
            )
        } else {
            PeerState(deviceId = beacon.deviceId, handle = handle, beacon = beacon)
        }
        if (idx >= 0) list[idx] = next else list.add(next)
        _snapshot.value = ClusterSnapshot(list)
        changed
    }

    /** nonce 去重窗口；true = 首次见到，false = 重放。 */
    suspend fun rememberNonce(nonce: String, now: Long = nowMillis()): Boolean = mutex.withLock {
        val it = seenNonces.entries.iterator()
        while (it.hasNext()) {
            if (now - it.next().value > nonceWindowMillis) it.remove()
        }
        if (seenNonces.containsKey(nonce)) return@withLock false
        seenNonces[nonce] = now
        true
    }

    suspend fun patch(deviceId: String, block: (PeerState) -> PeerState): PeerState? = mutex.withLock {
        val list = _snapshot.value.peers.toMutableList()
        val idx = list.indexOfFirst { it.deviceId == deviceId }
        if (idx < 0) return@withLock null
        val updated = block(list[idx])
        list[idx] = updated
        _snapshot.value = ClusterSnapshot(list)
        updated
    }

    suspend fun touch(deviceId: String, load: Float, batteryPct: Int?, charging: Boolean) {
        patch(deviceId) {
            it.copy(
                lastSeen = nowMillis(),
                load = load,
                card = it.card?.let { c ->
                    c.copy(device = c.device.copy(batteryPct = batteryPct, charging = charging, load = load))
                },
            )
        }
    }

    suspend fun remove(deviceId: String) = mutex.withLock {
        _snapshot.value = ClusterSnapshot(_snapshot.value.peers.filterNot { it.deviceId == deviceId })
    }

    /** 返回租约到期被剔除的 deviceId 列表。 */
    suspend fun prune(now: Long = nowMillis()): List<String> = mutex.withLock {
        val expired = _snapshot.value.peers
            .filter { !it.static && it.leaseUntil > 0L && it.leaseUntil <= now }
            .map { it.deviceId }
        if (expired.isNotEmpty()) {
            _snapshot.value = ClusterSnapshot(
                _snapshot.value.peers.filterNot { it.deviceId in expired },
            )
        }
        expired
    }

    /** 常驻 A2A 服务：跳过广播与握手，直接置为 READY。 */
    suspend fun registerStatic(card: AgentCard, handle: PeerHandle) = mutex.withLock {
        val agreed = NegotiationProposal.from(card, card).let {
            AgreedCapabilities(
                protocolVersion = it.protocolVersion,
                cipher = it.cipher,
                maxFrameBytes = it.maxFrameBytes,
                maxParallelTasks = it.maxParallelTasks,
                dataPolicy = it.dataPolicy,
                inputModes = it.inputModes,
                outputModes = it.outputModes,
                skillIds = it.selectedSkillIds,
                leaseMillis = it.leaseMillis,
                heartbeatMillis = it.heartbeatMillis,
            )
        }
        val peer = PeerState(
            deviceId = card.device.deviceId,
            handle = handle,
            beacon = Beacon.fromCard(card, listOf()),
            state = SessionState.READY,
            card = card,
            agreed = agreed,
            leaseUntil = Long.MAX_VALUE,
            static = true,
        )
        val list = _snapshot.value.peers.filterNot { it.deviceId == peer.deviceId } + peer
        _snapshot.value = ClusterSnapshot(list)
    }

    fun find(deviceId: String): PeerState? = snapshot.value.peers.firstOrNull { it.deviceId == deviceId }

    fun readyPeers(): List<PeerState> = snapshot.value.peers.filter {
        it.state == SessionState.READY || it.static
    }
}
