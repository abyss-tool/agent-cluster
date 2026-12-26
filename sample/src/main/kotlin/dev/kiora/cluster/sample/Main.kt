package dev.kiora.cluster.sample

import dev.kiora.cluster.ClusterNode
import dev.kiora.cluster.discovery.SessionState
import dev.kiora.cluster.model.*
import dev.kiora.cluster.transport.InMemoryBus
import dev.kiora.cluster.transport.InMemoryTransport
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first

/**
 * 无网络演示：手机（协调者）发现车机（OCR worker），握手协商后委派任务并回传结果。
 * 运行：gradle :sample:run
 */
fun main() = runBlocking {
    val bus = InMemoryBus()

    val phoneCard = AgentCard(
        name = "手机助理",
        version = "0.1.0",
        device = DeviceProfile("phone_01", DeviceType.PHONE, platform = "Android 16"),
        cluster = ClusterExtension(
            clusterId = "demo-cluster",
            roles = setOf(ClusterRole.COORDINATOR),
            dataPolicy = DataPolicy.CLUSTER_OK,
        ),
        description = "负责理解用户意图，并把任务委派给同一设备集群里的专精 Agent",
        skills = emptyList(),
        defaultInputModes = listOf("text/plain", "image/jpeg", "application/json"),
        defaultOutputModes = listOf("text/plain", "application/json"),
    )

    val carCard = AgentCard(
        name = "车机 OCR Agent",
        version = "0.1.0",
        device = DeviceProfile(
            deviceId = "car_headunit_01",
            deviceType = DeviceType.CAR_HEADUNIT,
            platform = "Android 14",
            batteryPct = 78,
            charging = true,
        ),
        cluster = ClusterExtension(
            clusterId = "demo-cluster",
            roles = setOf(ClusterRole.WORKER),
            dataPolicy = DataPolicy.CLUSTER_OK,
            maxParallelTasks = 2,
        ),
        description = "识别票据、路牌与仪表盘文字",
        skills = listOf(
            AgentSkill(
                id = "document-ocr",
                name = "票据识别",
                description = "输入图片或文字，输出逐行文字与位置",
                tags = listOf("ocr", "vision", "on-device"),
                inputModes = listOf("image/jpeg", "text/plain"),
                outputModes = listOf("application/json", "text/plain"),
            )
        ),
        defaultInputModes = listOf("text/plain", "image/jpeg", "application/json"),
        defaultOutputModes = listOf("text/plain", "application/json"),
    )

    val phone = ClusterNode(phoneCard, InMemoryTransport(bus))
    val car = ClusterNode(carCard, InMemoryTransport(bus))

    car.registerSkillHandler("document-ocr") { task ->
        TaskResult.completed(
            taskId = task.taskId,
            artifacts = listOf(
                TaskArtifact.text("识别完成：合计 128.00 元（${task.parts.size} 个输入 Part）"),
            ),
        )
    }

    val logJob = launch {
        phone.events.collect { event ->
            println("[phone] ${event.kind} peer=${event.deviceId ?: "-"} ${event.message}")
        }
    }

    phone.start()
    car.start()

    val snapshot = withTimeoutOrNull(5_000) {
        phone.peers.first { state -> state.peers.any { it.state == SessionState.READY } }
    }
    check(snapshot != null) { "握手未在 5 秒内完成" }
    println("握手完成：${snapshot.peers.joinToString { "${it.deviceId}=${it.state}" }}")
    println("协商能力：${snapshot.peers.first().agreed}")

    val first = phone.dispatch(
        requirement = TaskRequirement(
            skillId = "document-ocr",
            inputModes = listOf("text/plain"),
            dataPolicy = DataPolicy.CLUSTER_OK,
            timeoutMillis = 10_000,
        ),
        draft = ClusterTaskDraft(
            skillId = "document-ocr",
            parts = listOf(TaskPart.Text("识别这张票据")),
            contextId = "ctx_demo",
        ),
    )
    println("结果 1：${first.summary()}")

    // 大文本会触发 ChunkedFrames 分片（InMemoryTransport 上限 16 KB）
    val bigText = "票据内容 ".repeat(6_000)
    val second = phone.dispatch(
        requirement = TaskRequirement(
            skillId = "document-ocr",
            inputModes = listOf("text/plain"),
            dataPolicy = DataPolicy.CLUSTER_OK,
            timeoutMillis = 10_000,
        ),
        draft = ClusterTaskDraft(
            skillId = "document-ocr",
            parts = listOf(TaskPart.Text(bigText)),
            contextId = "ctx_demo",
        ),
    )
    println("结果 2（大帧分片）：${second.summary()}")

    logJob.cancel()
    phone.stop()
    car.stop()
}
