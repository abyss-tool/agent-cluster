package dev.kiora.cluster.routing

import dev.kiora.cluster.discovery.PeerRegistry
import dev.kiora.cluster.discovery.PeerState
import dev.kiora.cluster.discovery.SessionState
import dev.kiora.cluster.model.*
import dev.kiora.cluster.wire.nowMillis

interface SelectionPolicy {
    /** 分数越高越优先；返回负数表示硬拒绝（正常情况下已被 eligible 过滤）。 */
    fun score(peer: PeerState, requirement: TaskRequirement): Double
}

/** 负载、延迟、电量、能力标签、链路类型的加权打分。 */
object BalancedSelectionPolicy : SelectionPolicy {
    override fun score(peer: PeerState, requirement: TaskRequirement): Double {
        val load = peer.load.coerceIn(0f, 1f).toDouble()
        val latency = peer.latencyMillis.coerceAtMost(2_000).toDouble() / 2_000.0
        val battery = (peer.card?.device?.batteryPct ?: 100).coerceIn(0, 100).toDouble() / 100.0
        val affinity = if (requirement.tags.isEmpty()) {
            0.5
        } else {
            val tags = peer.card?.skills
                ?.filter { it.id == requirement.skillId }
                ?.flatMap { it.tags }
                ?.toSet() ?: emptySet()
            requirement.tags.count { it in tags }.toDouble() / requirement.tags.size
        }
        val transportBonus = when (peer.handle.kind) {
            TransportKind.LAN_TCP -> 1.0
            TransportKind.NEARBY -> 0.7
            TransportKind.CUSTOM -> 0.4
        }
        var score = 40 * (1 - load) + 20 * (1 - latency) + 15 * battery +
            15 * affinity + 10 * transportBonus
        if (requirement.preferredDeviceId == peer.deviceId) score += 25
        return score
    }
}

data class RouteTarget(val peer: PeerState, val score: Double)

class ClusterRouter(
    private val registry: PeerRegistry,
    private val policy: SelectionPolicy = BalancedSelectionPolicy,
    private val lowBatteryThreshold: Int = 20,
) {
    fun select(requirement: TaskRequirement): RouteTarget? {
        val now = nowMillis()
        return registry.readyPeers()
            .filter { eligible(it, requirement, now) }
            .map { RouteTarget(it, policy.score(it, requirement)) }
            .filter { it.score >= 0 }
            .maxByOrNull { it.score }
    }

    private fun eligible(peer: PeerState, req: TaskRequirement, now: Long): Boolean {
        if (peer.state != SessionState.READY && !peer.static) return false
        if (peer.static && !req.allowStaticPeers) return false
        if (!peer.static && peer.leaseUntil > 0L && peer.leaseUntil <= now) return false

        val agreed = peer.agreed
        val card = peer.card
        val skillOk = agreed?.skillIds?.contains(req.skillId) == true ||
            (agreed == null && card?.skills?.any { it.id == req.skillId } == true)
        if (!skillOk) return false

        val modes = agreed?.inputModes ?: card?.defaultInputModes ?: emptyList()
        if (req.inputModes.any { it !in modes }) return false

        val dataPolicy = agreed?.dataPolicy ?: card?.cluster?.dataPolicy ?: DataPolicy.LOCAL_ONLY
        if (dataPolicy > req.dataPolicy) return false

        val maxParallel = agreed?.maxParallelTasks ?: card?.cluster?.maxParallelTasks ?: 1
        if (peer.inFlightTasks >= maxParallel) return false

        val battery = card?.device?.batteryPct
        if (battery != null && battery < lowBatteryThreshold &&
            card?.device?.charging != true
        ) return false

        return true
    }
}
