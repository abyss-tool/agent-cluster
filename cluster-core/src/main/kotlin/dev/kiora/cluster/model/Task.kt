package dev.kiora.cluster.model

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject

/** 与 A2A TaskState 对齐，便于 cluster-a2a 桥直接映射。 */
@Serializable
enum class TaskState { SUBMITTED, WORKING, COMPLETED, FAILED, CANCELED, INPUT_REQUIRED, AUTH_REQUIRED }

@Serializable
sealed class TaskPart {
    @Serializable
    @SerialName("TEXT")
    data class Text(val text: String) : TaskPart()

    @Serializable
    @SerialName("DATA")
    data class Data(val data: JsonObject, val mime: String = "application/json") : TaskPart()

    /** 内联小文件；大文件请走 FileRef + 宿主授权的文件 ID。 */
    @Serializable
    @SerialName("FILE_INLINE")
    data class FileInline(
        val name: String,
        val mime: String,
        val base64: String,
        val sizeBytes: Long,
        val sha256: String? = null,
    ) : TaskPart()

    @Serializable
    @SerialName("FILE_REF")
    data class FileRef(
        val name: String,
        val mime: String,
        val uri: String,
        val sizeBytes: Long,
        val sha256: String? = null,
    ) : TaskPart()
}

@Serializable
data class TaskRequirement(
    val skillId: String,
    val inputModes: List<String> = listOf("text/plain"),
    val outputModes: List<String> = emptyList(),
    val dataPolicy: DataPolicy = DataPolicy.CLUSTER_OK,
    val timeoutMillis: Long = 30_000,
    val tags: List<String> = emptyList(),
    val maxFrameBytes: Int? = null,
    val preferredDeviceId: String? = null,
    val allowStaticPeers: Boolean = true,
)

@Serializable
data class ClusterTaskDraft(
    val skillId: String,
    val parts: List<TaskPart>,
    val contextId: String? = null,
)

@Serializable
data class ClusterTask(
    val taskId: String,
    val contextId: String,
    val skillId: String,
    val fromDeviceId: String,
    val parts: List<TaskPart>,
    val requirement: TaskRequirement,
    val createdAt: Long,
)

@Serializable
data class TaskArtifact(
    val name: String = "result",
    val mime: String = "text/plain",
    val parts: List<TaskPart> = emptyList(),
) {
    companion object {
        fun text(value: String, name: String = "result") =
            TaskArtifact(name = name, mime = "text/plain", parts = listOf(TaskPart.Text(value)))

        fun json(value: JsonObject, name: String = "result") =
            TaskArtifact(name = name, mime = "application/json", parts = listOf(TaskPart.Data(value)))
    }
}

@Serializable
data class TaskUsage(
    val inputTokens: Long? = null,
    val outputTokens: Long? = null,
    val elapsedMillis: Long? = null,
    val executorDeviceId: String? = null,
)

@Serializable
data class TaskResult(
    val taskId: String,
    val state: TaskState,
    val artifacts: List<TaskArtifact> = emptyList(),
    val message: String = "",
    val usage: TaskUsage? = null,
    val finishedAt: Long = System.currentTimeMillis(),
) {
    val isTerminal: Boolean
        get() = state != TaskState.SUBMITTED && state != TaskState.WORKING

    fun summary(): String = buildString {
        append(state.name)
        if (message.isNotEmpty()) append(": ").append(message)
        artifacts.flatMap { it.parts }.forEach { part ->
            if (part is TaskPart.Text) append("\n").append(part.text)
        }
    }

    companion object {
        fun completed(
            taskId: String,
            artifacts: List<TaskArtifact> = emptyList(),
            usage: TaskUsage? = null,
        ) = TaskResult(taskId, TaskState.COMPLETED, artifacts = artifacts, usage = usage)

        fun failed(taskId: String, reason: String) =
            TaskResult(taskId, TaskState.FAILED, message = reason)

        fun canceled(taskId: String, reason: String = "canceled") =
            TaskResult(taskId, TaskState.CANCELED, message = reason)
    }
}

@Serializable
enum class EventKind {
    PEER_DISCOVERED, PEER_READY, PEER_REJECTED, PEER_LOST,
    TASK_ASSIGNED, TASK_ACCEPTED, TASK_PROGRESS, TASK_COMPLETED, TASK_FAILED,
    HANDSHAKE_FAILED, TRANSPORT_ERROR,
}

@Serializable
data class ClusterEvent(
    val kind: EventKind,
    val deviceId: String? = null,
    val taskId: String? = null,
    val message: String = "",
    val at: Long = System.currentTimeMillis(),
)
