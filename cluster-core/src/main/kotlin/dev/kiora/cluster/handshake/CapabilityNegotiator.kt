package dev.kiora.cluster.handshake

import dev.kiora.cluster.model.*
import dev.kiora.cluster.wire.PROTOCOL_VERSION
import dev.kiora.cluster.wire.RejectCode
import dev.kiora.cluster.wire.nowMillis

/**
 * 提议由发现方基于两张卡片先求一次交集，被连接方再根据自己的卡片与资源上限收紧。
 * 这样不需要双向交换完整 Agent Card，握手仍然是 1 次 CARD_REQ/CARD_RES。
 */
object CapabilityNegotiator {

    data class Limits(
        val maxLeaseMillis: Long = 120_000,
        val minHeartbeatMillis: Long = 3_000,
        val requirePowerWhenLow: Boolean = true,
        val lowBatteryThreshold: Int = 20,
    )

    sealed class Outcome {
        data class Agreed(val agreed: AgreedCapabilities) : Outcome()
        data class Rejected(val code: RejectCode, val reason: String) : Outcome()
    }

    fun negotiate(
        local: AgentCard,
        proposal: NegotiationProposal,
        limits: Limits = Limits(),
    ): Outcome {
        if (PROTOCOL_VERSION !in local.capabilities.protocolVersions ||
            proposal.protocolVersion !in local.capabilities.protocolVersions
        ) {
            return Outcome.Rejected(RejectCode.NO_COMMON_VERSION, "protocol version mismatch")
        }
        if (proposal.cipher !in local.capabilities.cipherSuites) {
            return Outcome.Rejected(RejectCode.NO_COMMON_CIPHER, "no common cipher suite")
        }

        // 被连接方 = 执行方：用它真正接受的 MIME（默认 ∪ skill 声明）收紧提议
        val inputModes = proposal.inputModes.intersect(local.acceptedInputModes().toSet()).toList()
        val outputModes = proposal.outputModes.intersect(local.acceptedOutputModes().toSet()).toList()
        val skillIds = proposal.selectedSkillIds.intersect(local.skills.map { it.id }.toSet()).toList()
        // 集群里谁先收到 Beacon 谁发起握手，角色不是固定的：无 skill 的协调者也可能成为响应方。
        // 只要「本端可承接」或「对端可承接」任一方向有能力，会话就成立；
        // 两个方向都没有才拒绝。返回的 agreed 描述「本端可承接」（供发起方路由），
        // 响应方自己的路由视图用 [mirror] 翻转成「对端可承接」。
        val reverseOffered = proposal.initiatorSkillIds.isNotEmpty()
        if (skillIds.isEmpty() && !reverseOffered) {
            return Outcome.Rejected(RejectCode.NO_COMMON_SKILL, "no common skill")
        }
        if ((inputModes.isEmpty() || outputModes.isEmpty()) && !reverseOffered) {
            return Outcome.Rejected(RejectCode.NO_COMMON_MODE, "no common input/output MIME")
        }

        val dataPolicy = minOf(proposal.dataPolicy, local.cluster.dataPolicy)
        if (dataPolicy == DataPolicy.LOCAL_ONLY) {
            return Outcome.Rejected(
                RejectCode.POLICY_VIOLATION,
                "one side only allows local execution",
            )
        }

        val battery = local.device.batteryPct
        if (limits.requirePowerWhenLow && battery != null &&
            battery < limits.lowBatteryThreshold && !local.device.charging
        ) {
            return Outcome.Rejected(RejectCode.BUSY, "battery too low for delegated work")
        }

        val lease = minOf(proposal.leaseMillis, local.cluster.leaseMillis, limits.maxLeaseMillis)
        val heartbeat = maxOf(
            minOf(proposal.heartbeatMillis, local.cluster.heartbeatMillis),
            limits.minHeartbeatMillis,
        )

        return Outcome.Agreed(
            AgreedCapabilities(
                protocolVersion = proposal.protocolVersion,
                cipher = proposal.cipher,
                compression = proposal.compression,
                maxFrameBytes = minOf(proposal.maxFrameBytes, local.capabilities.maxFrameBytes),
                maxParallelTasks = minOf(proposal.maxParallelTasks, local.cluster.maxParallelTasks),
                dataPolicy = dataPolicy,
                inputModes = inputModes,
                outputModes = outputModes,
                skillIds = skillIds,
                leaseMillis = lease,
                heartbeatMillis = heartbeat,
                agreedAt = nowMillis(),
            )
        )
    }

    /**
     * 响应方视角的协商结果：对端（发起方）能承接的 skill / MIME。
     * 发起方没有 skill 时返回 null —— 响应方不得向它分派任何任务，沿用 agreed（其 skillIds 为空）。
     */
    fun mirror(proposal: NegotiationProposal, agreed: AgreedCapabilities): AgreedCapabilities =
        if (proposal.initiatorSkillIds.isEmpty()) agreed
        else agreed.mirrored(
            proposal.initiatorSkillIds, proposal.initiatorInputModes, proposal.initiatorOutputModes,
            proposal.initiatorMaxParallelTasks,
        )
}
