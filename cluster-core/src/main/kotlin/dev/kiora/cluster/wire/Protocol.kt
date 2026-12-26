package dev.kiora.cluster.wire

import dev.kiora.cluster.model.*
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*

const val PROTOCOL_VERSION: Int = 1

@Serializable
enum class FrameType {
    HELLO, HELLO_ACK, CARD_REQ, CARD_RES,
    NEGOTIATE, NEGOTIATE_ACK, READY, REJECT,
    HEARTBEAT, BYE,
    TASK_ASSIGN, TASK_ACCEPT, TASK_PROGRESS, TASK_RESULT, TASK_ERROR, TASK_CANCEL,
}

@Serializable
enum class RejectCode {
    CLUSTER_MISMATCH, AUTH_FAILED, REPLAY_DETECTED, CARD_DIGEST_MISMATCH,
    NO_COMMON_VERSION, NO_COMMON_CIPHER, NO_COMMON_MODE, NO_COMMON_SKILL,
    POLICY_VIOLATION, BUSY, PROTOCOL_ERROR, PEER_GONE,
}

@Serializable
data class ChunkInfo(val id: String, val index: Int, val total: Int)

/**
 * 集群内所有消息共用的信封。body 按 type 解释，保持为 JsonObject 以便
 * 非 Kotlin 设备（车机 / IoT）直接拼 JSON，也避免 sealed 多态的版本差异。
 */
@Serializable
data class ClusterFrame(
    val v: Int = PROTOCOL_VERSION,
    val id: String = Ids.new(),
    val session: String,
    val from: String,
    val to: String? = null,
    val type: FrameType,
    val ts: Long = nowMillis(),
    val nonce: String? = null,
    val body: JsonObject = JsonObject(emptyMap()),
    val chunk: ChunkInfo? = null,
) {
    val isChunked: Boolean get() = chunk != null
}

fun frame(
    session: String,
    from: String,
    type: FrameType,
    to: String? = null,
    body: JsonObject = JsonObject(emptyMap()),
    nonce: String? = null,
): ClusterFrame = ClusterFrame(
    session = session, from = from, to = to, type = type, body = body, nonce = nonce,
)

inline fun <reified T> frameBody(value: T): JsonObject =
    clusterJson.encodeToJsonElement(value).jsonObject

inline fun <reified T> ClusterFrame.bodyAs(): T =
    clusterJson.decodeFromJsonElement(body)

/** 广播摘要：不含完整 Agent Card，控制在 1 KB 内。 */
@Serializable
data class Beacon(
    val v: Int = PROTOCOL_VERSION,
    val clusterId: String,
    val deviceId: String,
    val deviceType: DeviceType,
    val cardVersion: Int,
    val cardDigest: String,
    val transports: List<TransportHint> = emptyList(),
    val skillTags: List<String> = emptyList(),
    val dataPolicy: DataPolicy = DataPolicy.CLUSTER_OK,
    val protocolVersions: List<Int> = listOf(PROTOCOL_VERSION),
    val ttlMillis: Long = 60_000,
    val publishedAt: Long = nowMillis(),
) {
    fun isExpired(at: Long = nowMillis()): Boolean = at - publishedAt > ttlMillis

    companion object {
        fun fromCard(
            card: AgentCard,
            hints: List<TransportHint>,
            publishedAt: Long = nowMillis(),
        ): Beacon = Beacon(
            clusterId = card.cluster.clusterId,
            deviceId = card.device.deviceId,
            deviceType = card.device.deviceType,
            cardVersion = card.cardVersion,
            cardDigest = card.digest(),
            transports = hints,
            skillTags = card.skills.flatMap { it.tags }.distinct().take(16),
            dataPolicy = card.cluster.dataPolicy,
            protocolVersions = card.capabilities.protocolVersions,
            ttlMillis = card.cluster.leaseMillis,
            publishedAt = publishedAt,
        )
    }
}

// ---------------- 握手消息体 ----------------

@Serializable
data class HelloBody(
    val nonce: String,
    val protocolVersions: List<Int>,
    val cipherSuites: List<String>,
    val proof: String = "",
    /** 发起方发起握手时看到的本端（响应方）卡片摘要；响应方据此识别「已被取代的旧 HELLO」。 */
    val targetCardDigest: String? = null,
)

@Serializable
data class HelloAckBody(val nonce: String, val peerNonce: String, val proof: String = "")

@Serializable
data class CardReqBody(val cardVersion: Int? = null)

@Serializable
data class CardResBody(val card: JsonObject, val cardDigest: String)

@Serializable
data class NegotiateBody(val proposal: NegotiationProposal)

@Serializable
data class NegotiateAckBody(val agreed: AgreedCapabilities)

@Serializable
data class ReadyBody(val leaseMillis: Long, val agreed: AgreedCapabilities)

@Serializable
data class RejectBody(val code: RejectCode, val reason: String)

// ---------------- 保活消息体 ----------------

@Serializable
data class HeartbeatBody(
    val load: Float = 0f,
    val batteryPct: Int? = null,
    val charging: Boolean = false,
    val at: Long = nowMillis(),
)

@Serializable
data class ByeBody(val reason: String = "bye")

// ---------------- 任务消息体 ----------------

@Serializable
data class TaskAssignBody(val task: ClusterTask, val agreed: AgreedCapabilities? = null)

@Serializable
data class TaskAcceptBody(val taskId: String, val startedAt: Long = nowMillis())

@Serializable
data class TaskProgressBody(val taskId: String, val progress: Float, val message: String = "")

@Serializable
data class TaskResultBody(val result: TaskResult)

@Serializable
data class TaskErrorBody(val taskId: String, val code: String, val message: String)

@Serializable
data class TaskCancelBody(val taskId: String, val reason: String = "canceled")
