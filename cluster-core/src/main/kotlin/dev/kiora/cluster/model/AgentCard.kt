package dev.kiora.cluster.model

import dev.kiora.cluster.wire.clusterJson
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import java.security.MessageDigest

@Serializable
enum class DeviceType { PHONE, TABLET, CAR_HEADUNIT, TV, IOT, DESKTOP, SERVER, OTHER }

@Serializable
enum class ClusterRole { COORDINATOR, WORKER, RELAY, OBSERVER }

/** 数据外发约束，序号越小越严格；协商时取双方更严格者。 */
@Serializable
enum class DataPolicy { LOCAL_ONLY, CLUSTER_OK, CLOUD_OK }

@Serializable
enum class TransportKind { LAN_TCP, NEARBY, CUSTOM }

@Serializable
data class DeviceProfile(
    val deviceId: String,
    val deviceType: DeviceType,
    val platform: String = "",
    val adkVersion: String = "",
    val batteryPct: Int? = null,
    val charging: Boolean = false,
    /** 0f..1f，由宿主上报，仅用于选点打分。 */
    val load: Float = 0f,
)

@Serializable
data class TransportHint(
    val kind: TransportKind,
    val host: String? = null,
    val port: Int? = null,
    val endpointName: String? = null,
)

@Serializable
data class AgentSkill(
    val id: String,
    val name: String,
    val description: String = "",
    val tags: List<String> = emptyList(),
    val inputModes: List<String> = emptyList(),
    val outputModes: List<String> = emptyList(),
    val examples: List<String> = emptyList(),
)

/** A2A 1.x supportedInterfaces 的一项。 */
@Serializable
data class AgentInterface(
    val url: String,
    val protocolBinding: String = "HTTPJSON",
    val protocolVersion: String = "1.0",
)

@Serializable
data class AgentCapabilities(
    val streaming: Boolean = false,
    val pushNotifications: Boolean = false,
    val extendedAgentCard: Boolean = false,
    /** 本集群线协议支持的版本，与 A2A 版本无关。 */
    val protocolVersions: List<Int> = listOf(1),
    val cipherSuites: List<String> = listOf("NONE"),
    val maxFrameBytes: Int = 16 * 1024,
    val requirePowerWhenLow: Boolean = false,
)

@Serializable
data class ClusterExtension(
    val clusterId: String,
    val roles: Set<ClusterRole> = setOf(ClusterRole.WORKER),
    val dataPolicy: DataPolicy = DataPolicy.CLUSTER_OK,
    val maxParallelTasks: Int = 1,
    val heartbeatMillis: Long = 15_000,
    val leaseMillis: Long = 60_000,
    /** 静态 Peer（如服务器 A2A Agent）跳过广播与心跳。 */
    val static: Boolean = false,
)

/**
 * 端侧 Agent Card：A2A 1.x 字段 + 设备/集群扩展。
 * securitySchemes 用 JsonObject、securityRequirements 用 JsonArray 透传（A2A 规范要求后者是数组），
 * 避免把 OpenAPI 风格的安全声明写死。
 */
@Serializable
data class AgentCard(
    val name: String,
    val version: String,
    val device: DeviceProfile,
    val cluster: ClusterExtension,
    val description: String = "",
    val skills: List<AgentSkill> = emptyList(),
    val defaultInputModes: List<String> = listOf("text/plain"),
    val defaultOutputModes: List<String> = listOf("text/plain"),
    val capabilities: AgentCapabilities = AgentCapabilities(),
    val supportedInterfaces: List<AgentInterface> = emptyList(),
    val securitySchemes: JsonObject = JsonObject(emptyMap()),
    val securityRequirements: JsonArray = JsonArray(emptyList()),
    val signatures: List<String> = emptyList(),
    val cardVersion: Int = 1,
    val publishedAt: Long = 0L,
)

/** 本卡实际能接受的输入 MIME：默认模式 ∪ 各 skill 声明的 inputModes。协商只看执行方的这张表。 */
fun AgentCard.acceptedInputModes(): List<String> =
    (defaultInputModes + skills.flatMap { it.inputModes }).distinct()

/** 本卡实际能产出的输出 MIME：默认模式 ∪ 各 skill 的 outputModes。 */
fun AgentCard.acceptedOutputModes(): List<String> =
    (defaultOutputModes + skills.flatMap { it.outputModes }).distinct()

/** 规范化摘要：忽略发布时间与签名，字段顺序由 data class 声明固定。 */
fun AgentCard.digest(): String {
    val canonical = clusterJson.encodeToString(copy(publishedAt = 0L, signatures = emptyList()))
    val hash = MessageDigest.getInstance("SHA-256").digest(canonical.toByteArray(Charsets.UTF_8))
    return "sha256:" + hash.joinToString("") { "%02x".format(it.toInt() and 0xff) }
}
