package dev.kiora.cluster.a2a

import dev.kiora.cluster.model.AgentCard
import dev.kiora.cluster.model.AgentSkill
import kotlinx.serialization.json.*

/**
 * 把端侧 AgentCard 映射成 A2A 1.x 的 /.well-known/agent-card.json。
 * 集群扩展字段不进卡片（A2A 客户端会忽略未知字段，但保持卡片干净更好）。
 */
class A2aCardPublisher(
    val localCard: AgentCard,
    private val lanHost: String,
    private val port: Int,
    // 本仓只实现了 JSON-RPC 2.0 绑定（WellKnownCardServer），卡片声明必须与实现一致，
    // 否则按 HTTPJSON 绑定发请求的 A2A 客户端会拿到 -32601。
    private val protocolBinding: String = "JSONRPC",
    private val protocolVersion: String = "1.0",
) {
    fun baseUrl(): String = "http://$lanHost:$port/"

    fun cardJson(): JsonObject = buildJsonObject {
        put("name", localCard.name)
        put("description", localCard.description)
        put("version", localCard.version)

        putJsonArray("supportedInterfaces") {
            val declared = localCard.supportedInterfaces
            if (declared.isEmpty()) {
                addJsonObject {
                    put("url", baseUrl())
                    put("protocolBinding", protocolBinding)
                    put("protocolVersion", protocolVersion)
                }
            } else {
                declared.forEach { iface ->
                    addJsonObject {
                        put("url", iface.url)
                        put("protocolBinding", iface.protocolBinding)
                        put("protocolVersion", iface.protocolVersion)
                    }
                }
            }
        }

        putJsonObject("capabilities") {
            put("streaming", localCard.capabilities.streaming)
            put("pushNotifications", localCard.capabilities.pushNotifications)
            put("extendedAgentCard", localCard.capabilities.extendedAgentCard)
        }

        put("defaultInputModes", stringArray(localCard.defaultInputModes))
        put("defaultOutputModes", stringArray(localCard.defaultOutputModes))

        putJsonArray("skills") {
            localCard.skills.forEach { skill -> addJsonObject { writeSkill(skill) } }
        }

        if (localCard.securitySchemes.isNotEmpty()) {
            put("securitySchemes", localCard.securitySchemes)
        }
        if (localCard.securityRequirements.isNotEmpty()) {
            put("securityRequirements", localCard.securityRequirements)
        }
        if (localCard.signatures.isNotEmpty()) {
            put("signatures", stringArray(localCard.signatures))
        }
    }

    private fun JsonObjectBuilder.writeSkill(skill: AgentSkill) {
        put("id", skill.id)
        put("name", skill.name)
        put("description", skill.description)
        put("tags", stringArray(skill.tags))
        put("inputModes", stringArray(skill.inputModes.ifEmpty { localCard.defaultInputModes }))
        put("outputModes", stringArray(skill.outputModes.ifEmpty { localCard.defaultOutputModes }))
        put("examples", stringArray(skill.examples))
    }

    private fun stringArray(values: List<String>): JsonArray =
        JsonArray(values.map { JsonPrimitive(it) })
}
