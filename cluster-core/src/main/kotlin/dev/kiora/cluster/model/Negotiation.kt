package dev.kiora.cluster.model

import kotlinx.serialization.Serializable

@Serializable
data class NegotiationProposal(
    val protocolVersion: Int,
    val cipher: String = "NONE",
    val compression: String = "NONE",
    val maxFrameBytes: Int,
    val maxParallelTasks: Int,
    val dataPolicy: DataPolicy,
    val inputModes: List<String>,
    val outputModes: List<String>,
    val selectedSkillIds: List<String>,
    val leaseMillis: Long,
    val heartbeatMillis: Long,
    /** 反向通道：发起方自己能提供的 skill / MIME（让响应方也能向发起方分派任务）。 */
    val initiatorSkillIds: List<String> = emptyList(),
    val initiatorInputModes: List<String> = emptyList(),
    val initiatorOutputModes: List<String> = emptyList(),
    /** 发起方能同时承接的任务数（反向通道用）。 */
    val initiatorMaxParallelTasks: Int = 1,
) {
    companion object {
        fun from(local: AgentCard, remote: AgentCard): NegotiationProposal {
            val versions = local.capabilities.protocolVersions
                .intersect(remote.capabilities.protocolVersions.toSet())
            return NegotiationProposal(
                protocolVersion = versions.maxOrNull() ?: 1,
                cipher = (local.capabilities.cipherSuites.toSet()
                    .intersect(remote.capabilities.cipherSuites.toSet()) - "NONE")
                    .firstOrNull() ?: "NONE",
                maxFrameBytes = minOf(
                    local.capabilities.maxFrameBytes,
                    remote.capabilities.maxFrameBytes,
                ),
                // 并发度只看执行方（remote）：协调者不执行任务，它自己的 maxParallelTasks
                // 不应把 worker 的并发能力压到 1；响应方 negotiate() 还会再与自己的上限取小。
                maxParallelTasks = remote.cluster.maxParallelTasks,
                dataPolicy = minOf(local.cluster.dataPolicy, remote.cluster.dataPolicy),
                // 会话描述「被连接方（执行方）在本链路可提供的能力」：
                // 协调者只是转发，不必支持 image/jpeg 之类的执行方 MIME，
                // 否则协调者未声明的模式会在协商时被交集吃掉，OCR 类任务必然 NO_CAPABLE_PEER。
                inputModes = remote.acceptedInputModes(),
                outputModes = remote.acceptedOutputModes(),
                selectedSkillIds = remote.skills.map { it.id }.distinct(),
                initiatorSkillIds = local.skills.map { it.id }.distinct(),
                initiatorInputModes = local.acceptedInputModes(),
                initiatorOutputModes = local.acceptedOutputModes(),
                initiatorMaxParallelTasks = local.cluster.maxParallelTasks,
                leaseMillis = minOf(local.cluster.leaseMillis, remote.cluster.leaseMillis),
                heartbeatMillis = minOf(local.cluster.heartbeatMillis, remote.cluster.heartbeatMillis),
            )
        }
    }
}

/** 与 sessionId 绑定的协商结果，任务分派时随 TASK_ASSIGN 下发。 */
@Serializable
data class AgreedCapabilities(
    val protocolVersion: Int,
    val cipher: String = "NONE",
    val compression: String = "NONE",
    val maxFrameBytes: Int,
    val maxParallelTasks: Int,
    val dataPolicy: DataPolicy,
    val inputModes: List<String>,
    val outputModes: List<String>,
    val skillIds: List<String>,
    val leaseMillis: Long,
    val heartbeatMillis: Long,
    val agreedAt: Long = System.currentTimeMillis(),
) {
    fun supports(skillId: String, inputModes: List<String>, policy: DataPolicy): Boolean =
        skillId in skillIds &&
            (inputModes.isEmpty() || inputModes.all { it in this.inputModes }) &&
            this.dataPolicy <= policy

    fun toProposal(): NegotiationProposal = NegotiationProposal(
        protocolVersion = protocolVersion,
        cipher = cipher,
        compression = compression,
        maxFrameBytes = maxFrameBytes,
        maxParallelTasks = maxParallelTasks,
        dataPolicy = dataPolicy,
        inputModes = inputModes,
        outputModes = outputModes,
        selectedSkillIds = skillIds,
        leaseMillis = leaseMillis,
        heartbeatMillis = heartbeatMillis,
    )

    /** 把「执行方能力」视图翻转为「对端（发起方）能力」视图，供响应方的路由表使用。 */
    fun mirrored(
        skillIds: List<String>,
        inputModes: List<String>,
        outputModes: List<String>,
        maxParallelTasks: Int = this.maxParallelTasks,
    ): AgreedCapabilities = copy(
        skillIds = skillIds,
        inputModes = inputModes,
        outputModes = outputModes,
        maxParallelTasks = maxParallelTasks,
    )
}
