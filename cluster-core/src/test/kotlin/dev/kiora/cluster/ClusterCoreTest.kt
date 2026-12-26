package dev.kiora.cluster

import dev.kiora.cluster.discovery.PeerRegistry
import dev.kiora.cluster.discovery.SessionState
import dev.kiora.cluster.handshake.CapabilityNegotiator
import dev.kiora.cluster.handshake.HandshakeEngine
import dev.kiora.cluster.model.AgentCard
import dev.kiora.cluster.model.AgentSkill
import dev.kiora.cluster.model.ClusterExtension
import dev.kiora.cluster.model.ClusterRole
import dev.kiora.cluster.model.ClusterTaskDraft
import dev.kiora.cluster.model.TaskArtifact
import dev.kiora.cluster.model.TaskResult
import dev.kiora.cluster.model.TransportHint
import dev.kiora.cluster.model.DataPolicy
import dev.kiora.cluster.model.DeviceProfile
import dev.kiora.cluster.model.DeviceType
import dev.kiora.cluster.model.NegotiationProposal
import dev.kiora.cluster.model.TaskPart
import dev.kiora.cluster.model.TaskRequirement
import dev.kiora.cluster.model.TaskState
import dev.kiora.cluster.routing.ClusterRouter
import dev.kiora.cluster.transport.InMemoryBus
import dev.kiora.cluster.transport.InMemoryTransport
import dev.kiora.cluster.transport.PeerHandle
import dev.kiora.cluster.trust.PinTrustPolicy
import dev.kiora.cluster.wire.Beacon
import dev.kiora.cluster.wire.ChunkedFrames
import dev.kiora.cluster.wire.ClusterFrame
import dev.kiora.cluster.wire.FrameType
import dev.kiora.cluster.wire.HelloBody
import dev.kiora.cluster.wire.Ids
import dev.kiora.cluster.wire.bodyAs
import dev.kiora.cluster.wire.clusterJson
import dev.kiora.cluster.wire.frame
import dev.kiora.cluster.wire.frameBody
import dev.kiora.cluster.wire.nowMillis
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/** 两节点演示拓扑：手机（协调者，无 skill）+ 车机（OCR worker）。 */
internal fun phoneCard(id: String = "phone_01") = AgentCard(
    name = "手机助理",
    version = "0.1.0",
    device = DeviceProfile(id, DeviceType.PHONE, platform = "Android 16"),
    cluster = ClusterExtension(clusterId = "demo-cluster", roles = setOf(ClusterRole.COORDINATOR)),
    skills = emptyList(),
    // 协调者只会转发纯文本：没有 image/jpeg
    defaultInputModes = listOf("text/plain"),
    defaultOutputModes = listOf("text/plain"),
)

internal fun carCard(id: String = "car_headunit_01") = AgentCard(
    name = "车机 OCR Agent",
    version = "0.1.0",
    device = DeviceProfile(id, DeviceType.CAR_HEADUNIT, platform = "Android 14", batteryPct = 78, charging = true),
    cluster = ClusterExtension(
        clusterId = "demo-cluster",
        roles = setOf(ClusterRole.WORKER),
        dataPolicy = DataPolicy.CLUSTER_OK,
        maxParallelTasks = 2,
    ),
    skills = listOf(
        AgentSkill(
            id = "document-ocr",
            name = "票据识别",
            tags = listOf("ocr", "vision"),
            inputModes = listOf("image/jpeg", "text/plain"),
            outputModes = listOf("application/json", "text/plain"),
        ),
    ),
    defaultInputModes = listOf("text/plain"),
    defaultOutputModes = listOf("text/plain"),
)

internal fun ocrRequirement(inputModes: List<String> = listOf("image/jpeg"), timeout: Long = 5_000) =
    TaskRequirement(skillId = "document-ocr", inputModes = inputModes, timeoutMillis = timeout)

internal suspend fun ClusterNode.awaitPeerReady(deviceId: String, timeout: Long = 5_000): dev.kiora.cluster.discovery.PeerState? =
    withTimeoutOrNull(timeout) { peers.first { s -> s.peers.any { it.deviceId == deviceId && it.state == SessionState.READY } } }
        ?.peers?.first { it.deviceId == deviceId }

internal fun ClusterNode.peerOf(deviceId: String) = peers.value.peers.firstOrNull { it.deviceId == deviceId }

class ClusterHandshakeTest {

    @Test
    fun `two nodes reach READY and the coordinator may lack the executor's MIME`() = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus))
        phone.start()
        car.start()
        try {
            val fromPhone = phone.awaitPeerReady("car_headunit_01")
            val fromCar = car.awaitPeerReady("phone_01")
            assertNotNull(fromPhone, "phone should see car READY")
            assertNotNull(fromCar, "car should see phone READY")

            val agreed = assertNotNull(fromPhone.agreed)
            assertEquals(listOf("document-ocr"), agreed.skillIds)
            // P0 回归：协商取执行方（车机）skill 的 inputModes，不被协调者的默认模式交集吃掉
            assertTrue("image/jpeg" in agreed.inputModes, "executor skill MIME must survive negotiation: ${agreed.inputModes}")
            assertEquals(DataPolicy.CLUSTER_OK, agreed.dataPolicy)
            // 车机视角：手机没有 skill，车机不能向手机分派任何任务
            assertTrue(fromCar.agreed!!.skillIds.isEmpty(), "coordinator offers no skills: ${fromCar.agreed}")
        } finally {
            phone.stop()
            car.stop()
        }
    }

    @Test
    fun `matching PIN authenticates and mismatched PIN rejects with AUTH_FAILED`() = runBlocking {
        val okBus = InMemoryBus()
        val a = ClusterNode(phoneCard(), InMemoryTransport(okBus), trustPolicy = PinTrustPolicy("1234"))
        val b = ClusterNode(carCard(), InMemoryTransport(okBus), trustPolicy = PinTrustPolicy("1234"))
        a.start()
        b.start()
        assertNotNull(a.awaitPeerReady("car_headunit_01"), "same PIN must reach READY")
        a.stop()
        b.stop()

        val badBus = InMemoryBus()
        val c = ClusterNode(phoneCard("phone_bad"), InMemoryTransport(badBus), trustPolicy = PinTrustPolicy("1234"))
        val d = ClusterNode(carCard("car_bad"), InMemoryTransport(badBus), trustPolicy = PinTrustPolicy("0000"))
        val failures = ArrayList<String>()
        val collector = launch { d.events.collect { if (it.kind == dev.kiora.cluster.model.EventKind.HANDSHAKE_FAILED) failures += it.message } }
        c.start()
        d.start()
        assertEquals(null, c.awaitPeerReady("car_bad", 1_500), "mismatched PIN must never be READY")
        withTimeoutOrNull(1_000) { while (failures.isEmpty()) delay(50) }
        collector.cancel()
        assertTrue(failures.any { it.startsWith("AUTH_FAILED") }, "expected AUTH_FAILED, got $failures")
        c.stop()
        d.stop()
    }

    @Test
    fun `periodic beacon during an in-flight handshake keeps the same nonce`() = runBlocking {
        val registry = PeerRegistry()
        val card = phoneCard()
        val engine = HandshakeEngine({ card }, dev.kiora.cluster.trust.OpenTrustPolicy, registry)
        val handle = PeerHandle("car_headunit_01", dev.kiora.cluster.model.TransportKind.CUSTOM, "car")
        val beacon = Beacon.fromCard(carCard(), listOf(TransportHint(dev.kiora.cluster.model.TransportKind.CUSTOM)))

        val first = engine.onBeacon(beacon, handle).filterIsInstance<HandshakeEngine.Action.Send>().single()
        val second = engine.onBeacon(beacon, handle).filterIsInstance<HandshakeEngine.Action.Send>().single()
        assertEquals(FrameType.HELLO, first.frame.type)
        assertEquals(first.frame.session, second.frame.session, "session must be reused while HELLO is in flight")
        assertEquals(first.frame.bodyAs<HelloBody>().nonce, second.frame.bodyAs<HelloBody>().nonce, "nonce must not be regenerated")
    }

    @Test
    fun `a replayed HELLO never resets an established session but a fresh one starts a new handshake`() = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus))
        phone.start()
        car.start()
        try {
            val established = assertNotNull(car.awaitPeerReady("phone_01"))
            val sessionBefore = established.sessionId
            val nonceBefore = established.nonce
            assertNotNull(nonceBefore)

            // 重放：同 nonce 的 HELLO 再次到达 —— 必须原样再 ACK，不能拆掉 READY 会话
            bus.deliver(
                "car_headunit_01",
                frame(sessionBefore!!, "phone_01", FrameType.HELLO, to = "car_headunit_01",
                    body = frameBody(HelloBody(nonceBefore, listOf(1), listOf("NONE")))),
            )
            delay(200)
            val after = assertNotNull(car.peerOf("phone_01"))
            assertEquals(SessionState.READY, after.state, "replayed HELLO must not tear down a READY session")
            assertEquals(sessionBefore, after.sessionId, "replayed HELLO must not replace the session id")

            // 全新 nonce：视为对端重新发起握手（例如它更新了卡片），不能被当成迟到帧忽略
            bus.deliver(
                "car_headunit_01",
                frame("s_new_attempt", "phone_01", FrameType.HELLO, to = "car_headunit_01",
                    body = frameBody(HelloBody("brand-new-" + Ids.new(), listOf(1), listOf("NONE")))),
            )
            delay(200)
            val rehandshaking = assertNotNull(car.peerOf("phone_01"))
            assertTrue(rehandshaking.state != SessionState.READY, "a fresh HELLO must start a new handshake, got ${rehandshaking.state}")
        } finally {
            phone.stop()
            car.stop()
        }
    }

    @Test
    fun `updateCard bumps the beacon digest and the peer re-handshakes onto the new card`() = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus))
        phone.start()
        car.start()
        try {
            assertNotNull(car.awaitPeerReady("phone_01"))
            val v2 = phone.card.copy(cardVersion = 2, description = "升级后的助理")
            assertTrue(phone.updateCard(v2), "cardVersion 2 > 1 must be accepted")
            assertEquals(false, phone.updateCard(v2.copy(cardVersion = 2)), "same version must be rejected")
            assertEquals(false, phone.updateCard(v2.copy(cardVersion = 1)), "older version must be rejected")

            val refreshed = withTimeoutOrNull(5_000) {
                car.peers.first { s -> s.peers.any { it.deviceId == "phone_01" && it.card?.cardVersion == 2 && it.state == SessionState.READY } }
            }
            assertNotNull(refreshed, "peer must end up READY on cardVersion 2")
        } finally {
            phone.stop()
            car.stop()
        }
    }
}


class HandshakeStressTest {

    private fun ClusterNode.dumpPeers(): String =
        peers.value.peers.joinToString { "${it.deviceId}:${it.state}:n=${it.nonce?.take(4)}:pn=${it.peerNonce?.take(4)}" }

    /** 交错启动 + 随机让出，覆盖「HELLO 先于 Beacon 到达」等竞态；每一轮双方都必须 READY。 */
    @Test
    fun `two nodes converge to READY under staggered starts`() = runBlocking {
        repeat(ROUNDS) { round ->
            val bus = InMemoryBus()
            val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
            val car = ClusterNode(carCard(), InMemoryTransport(bus))
            val events = java.util.Collections.synchronizedList(ArrayList<String>())
            val c1 = launch { phone.events.collect { events += "[phone] ${it.kind} ${it.deviceId ?: "-"} ${it.message}" } }
            val c2 = launch { car.events.collect { events += "[car] ${it.kind} ${it.deviceId ?: "-"} ${it.message}" } }
            when (round % 3) {
                0 -> { phone.start(); yield(); car.start() }
                1 -> { car.start(); yield(); phone.start() }
                else -> { phone.start(); car.start() }
            }
            try {
                val p = phone.awaitPeerReady("car_headunit_01", timeout = 5_000)
                val c = car.awaitPeerReady("phone_01", timeout = 5_000)
                assertNotNull(p, "round $round: phone not READY; phone.peers=${phone.dumpPeers()} car.peers=${car.dumpPeers()} events=${events.take(12)}")
                assertNotNull(c, "round $round: car not READY; phone.peers=${phone.dumpPeers()} car.peers=${car.dumpPeers()} events=${events.take(12)}")
                // 不论谁先发起握手，两边的路由视图都必须是「对端能承接什么」
                assertEquals(listOf("document-ocr"), phone.peerOf("car_headunit_01")?.agreed?.skillIds, "round $round: phone view")
                assertTrue(car.peerOf("phone_01")?.agreed?.skillIds.isNullOrEmpty(), "round $round: car view")
            } finally {
                c1.cancel(); c2.cancel()
                phone.stop()
                car.stop()
            }
        }
    }

    private companion object {
        const val ROUNDS = 60
    }
}

class ClusterDispatchTest {

    private fun topology(block: suspend CoroutineScope.(InMemoryBus, ClusterNode, ClusterNode) -> Unit) = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus))
        car.registerSkillHandler("document-ocr") { task ->
            TaskResult.completed(
                taskId = task.taskId,
                artifacts = listOf(TaskArtifact.text("识别完成：${task.parts.size} 个输入 Part")),
            )
        }
        phone.start()
        car.start()
        try {
            assertNotNull(phone.awaitPeerReady("car_headunit_01"))
            block(this, bus, phone, car)
        } finally {
            phone.stop()
            car.stop()
        }
    }

    @Test
    fun `dispatch delivers the task and returns the executor's artifact`() = topology { _, phone, car ->
        val result = phone.dispatch(ocrRequirement(), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("识别这张票据")), "ctx_1"))
        assertEquals(TaskState.COMPLETED, result.state)
        assertTrue(result.summary().contains("识别完成"), result.summary())
        assertEquals("car_headunit_01", result.usage?.executorDeviceId)
        assertEquals(0, car.peerOf("phone_01")?.inFlightTasks ?: 0)
    }

    @Test
    fun `large payloads are chunked and reassembled transparently`() = topology { _, phone, _ ->
        val big = "票据内容 ".repeat(6_000)
        val result = phone.dispatch(ocrRequirement(), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text(big)), "ctx_big"))
        assertEquals(TaskState.COMPLETED, result.state, result.message)
    }

    @Test
    fun `timeout fails the task and releases the in-flight slot`() = topology { _, phone, car ->
        car.registerSkillHandler("document-ocr") { task ->
            delay(3_000)
            TaskResult.completed(task.taskId)
        }
        val result = phone.dispatch(ocrRequirement(timeout = 300), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("慢")), "ctx_slow"))
        assertEquals(TaskState.FAILED, result.state)
        assertEquals("TIMEOUT", result.message)
        delay(200)
        assertEquals(0, phone.peerOf("car_headunit_01")?.inFlightTasks ?: -1, "in-flight slot must be released after timeout")
    }

    @Test
    fun `cancelling the dispatch coroutine releases the in-flight slot`() = topology { _, phone, car ->
        car.registerSkillHandler("document-ocr") { task ->
            delay(3_000)
            TaskResult.completed(task.taskId)
        }
        val job = async(start = CoroutineStart.UNDISPATCHED) {
            phone.dispatch(ocrRequirement(timeout = 30_000), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("慢")), "ctx_cancel"))
        }
        delay(200)
        assertEquals(1, phone.peerOf("car_headunit_01")?.inFlightTasks)
        job.cancelAndJoin()
        delay(200)
        assertEquals(0, phone.peerOf("car_headunit_01")?.inFlightTasks, "cancel must run the finally cleanup")
    }

    @Test
    fun `a skill nobody in the cluster serves fails with NO_CAPABLE_PEER`() = topology { _, phone, _ ->
        val result = phone.dispatch(
            TaskRequirement(skillId = "translate", inputModes = listOf("text/plain"), timeoutMillis = 1_000),
            ClusterTaskDraft("translate", listOf(TaskPart.Text("x")), "ctx_nobody"),
        )
        assertEquals(TaskState.FAILED, result.state)
        assertEquals("NO_CAPABLE_PEER", result.message)
    }

    @Test
    fun `executor without a handler answers TASK_ERROR`() = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus)) // 不注册 handler
        phone.start()
        car.start()
        try {
            assertNotNull(phone.awaitPeerReady("car_headunit_01"))
            val result = phone.dispatch(ocrRequirement(), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("x")), "ctx_err"))
            assertEquals(TaskState.FAILED, result.state)
            assertTrue("NO_SKILL_HANDLER" in result.message, result.message)
        } finally {
            phone.stop()
            car.stop()
        }
    }

    @Test
    fun `executor exceptions become FAILED results instead of hanging`() = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus))
        car.registerSkillHandler("document-ocr") { error("ocr engine crashed") }
        phone.start()
        car.start()
        try {
            assertNotNull(phone.awaitPeerReady("car_headunit_01"))
            val result = phone.dispatch(ocrRequirement(), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("x")), "ctx_crash"))
            assertEquals(TaskState.FAILED, result.state)
            assertTrue("ocr engine crashed" in result.message, result.message)
        } finally {
            phone.stop()
            car.stop()
        }
    }

    @Test
    fun `maxParallelTasks gates how many tasks are in flight`() = topology { _, phone, car ->
        // 由测试控制放行：两个任务都卡在执行方，第三个必须被并发上限挡住
        val release = CompletableDeferred<Unit>()
        car.registerSkillHandler("document-ocr") { task -> release.await(); TaskResult.completed(task.taskId) }
        val first = async { phone.dispatch(ocrRequirement(timeout = 5_000), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("1")), "c1")) }
        val second = async { phone.dispatch(ocrRequirement(timeout = 5_000), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("2")), "c2")) }
        withTimeoutOrNull(2_000) { while ((phone.peerOf("car_headunit_01")?.inFlightTasks ?: 0) < 2) delay(20) }
        assertEquals(2, phone.peerOf("car_headunit_01")?.inFlightTasks)
        val third = phone.dispatch(ocrRequirement(timeout = 200), ClusterTaskDraft("document-ocr", listOf(TaskPart.Text("3")), "c3"))
        assertEquals("NO_CAPABLE_PEER", third.message, "third task must not be routed while two are in flight")
        release.complete(Unit)
        assertEquals(TaskState.COMPLETED, first.await().state)
        assertEquals(TaskState.COMPLETED, second.await().state)
        withTimeoutOrNull(2_000) { while ((phone.peerOf("car_headunit_01")?.inFlightTasks ?: 1) > 0) delay(20) }
        assertEquals(0, phone.peerOf("car_headunit_01")?.inFlightTasks)
    }
}

class ChunkAssemblerTest {

    @Test
    fun `split and assemble round-trips a large frame`() {
        val payload = buildString { repeat(20_000) { append("中文✓") } }
        val original = frame("s", "a", FrameType.TASK_ASSIGN, to = "b", body = frameBody(mapOf("k" to payload)))
        val parts = ChunkedFrames.split(original, 4_096)
        assertTrue(parts.size > 1, "expected chunking, got ${parts.size} parts")
        val assembled = ChunkedFrames.assemble(parts.shuffled())
        assertEquals(original, assembled)
    }

    @Test
    fun `incomplete or mixed chunk sets assemble to null`() {
        val original = frame("s", "a", FrameType.TASK_ASSIGN, body = frameBody(mapOf("k" to "x".repeat(30_000))))
        val parts = ChunkedFrames.split(original, 2_048)
        assertEquals(null, ChunkedFrames.assemble(parts.drop(1)), "missing piece must not assemble")
        val other = ChunkedFrames.split(original.copy(session = "other"), 2_048)
        assertEquals(null, ChunkedFrames.assemble(parts + other), "mixed chunk ids must not assemble")
    }

    @Test
    fun `stale partial chunks are evicted and bounded`() {
        var now = 1_000L
        val assembler = ChunkAssembler(maxAgeMillis = 1_000, maxPendingChunks = 2, clock = { now })
        val big = frame("s", "a", FrameType.TASK_ASSIGN, body = frameBody(mapOf("k" to "x".repeat(10_000))))
        val parts = ChunkedFrames.split(big, 1_500)
        assertTrue(parts.size >= 3)
        assertEquals(null, assembler.feed(parts[0]))
        assertEquals(1, assembler.pendingCount())
        now += 1_001
        assertEquals(null, assembler.feed(parts[0].copy(chunk = parts[0].chunk!!.copy(id = "fresh"))))
        assertEquals(1, assembler.pendingCount(), "expired chunk must be dropped before adding the fresh one")
        assertEquals(null, assembler.feed(parts[0].copy(chunk = parts[0].chunk!!.copy(id = "fresh2"))))
        assertEquals(null, assembler.feed(parts[0].copy(chunk = parts[0].chunk!!.copy(id = "fresh3"))))
        assertTrue(assembler.pendingCount() <= 2, "pending chunks must be bounded")
    }

    @Test
    fun `duplicate pieces do not double count`() {
        val assembler = ChunkAssembler()
        val big = frame("s", "a", FrameType.TASK_ASSIGN, body = frameBody(mapOf("k" to "x".repeat(10_000))))
        val parts = ChunkedFrames.split(big, 1_500)
        parts.dropLast(1).forEach { assertEquals(null, assembler.feed(it)) }
        assertEquals(null, assembler.feed(parts[0]), "a duplicate piece must not complete the chunk")
        assertEquals(1, assembler.pendingCount())
        assertEquals(big, assembler.feed(parts.last()))
        assertEquals(0, assembler.pendingCount())
    }
}

class NegotiationAndRouterTest {

    @Test
    fun `proposal advertises the executor's skill MIME, not the coordinator's`() {
        val proposal = NegotiationProposal.from(phoneCard(), carCard())
        assertTrue("image/jpeg" in proposal.inputModes)
        assertTrue("application/json" in proposal.outputModes)
        assertEquals(listOf("document-ocr"), proposal.selectedSkillIds)
    }

    @Test
    fun `LOCAL_ONLY on either side is rejected`() {
        val proposal = NegotiationProposal.from(phoneCard(), carCard())
        val local = carCard().copy(cluster = carCard().cluster.copy(dataPolicy = DataPolicy.LOCAL_ONLY))
        val outcome = CapabilityNegotiator.negotiate(local, proposal)
        assertTrue(outcome is CapabilityNegotiator.Outcome.Rejected)
        assertEquals(dev.kiora.cluster.wire.RejectCode.POLICY_VIOLATION, (outcome as CapabilityNegotiator.Outcome.Rejected).code)
    }

    @Test
    fun `low battery rejects with BUSY unless charging`() {
        val proposal = NegotiationProposal.from(phoneCard(), carCard())
        val limits = CapabilityNegotiator.Limits(requirePowerWhenLow = true, lowBatteryThreshold = 20)
        val drained = carCard().copy(device = carCard().device.copy(batteryPct = 10, charging = false))
        val outcome = CapabilityNegotiator.negotiate(drained, proposal, limits)
        assertEquals(dev.kiora.cluster.wire.RejectCode.BUSY, (outcome as CapabilityNegotiator.Outcome.Rejected).code)
        val charging = drained.copy(device = drained.device.copy(charging = true))
        assertTrue(CapabilityNegotiator.negotiate(charging, proposal, limits) is CapabilityNegotiator.Outcome.Agreed)
    }

    @Test
    fun `router filters by skill, MIME, policy and parallelism`() = runBlocking {
        val registry = PeerRegistry()
        val router = ClusterRouter(registry)
        val car = carCard()
        val handle = PeerHandle(car.device.deviceId, dev.kiora.cluster.model.TransportKind.CUSTOM, "car")
        val agreed = CapabilityNegotiator.negotiate(car, NegotiationProposal.from(phoneCard(), car))
            .let { it as CapabilityNegotiator.Outcome.Agreed }.agreed
        registry.onBeacon(Beacon.fromCard(car, listOf()), handle)
        registry.patch(car.device.deviceId) { it.copy(state = SessionState.READY, card = car, agreed = agreed, leaseUntil = nowMillis() + 60_000) }

        assertNotNull(router.select(TaskRequirement("document-ocr", inputModes = listOf("image/jpeg"))))
        assertEquals(null, router.select(TaskRequirement("translate")), "unknown skill must not route")
        assertEquals(null, router.select(TaskRequirement("document-ocr", inputModes = listOf("video/mp4"))), "unsupported MIME must not route")
        assertEquals(null, router.select(TaskRequirement("document-ocr", inputModes = listOf("text/plain"), dataPolicy = DataPolicy.LOCAL_ONLY)),
            "LOCAL_ONLY request cannot be served by a CLUSTER_OK peer")

        registry.patch(car.device.deviceId) { it.copy(inFlightTasks = 2) }
        assertEquals(null, router.select(TaskRequirement("document-ocr", inputModes = listOf("text/plain"))), "maxParallelTasks=2 must gate")
    }
}
