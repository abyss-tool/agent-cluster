package dev.kiora.cluster

import dev.kiora.cluster.discovery.ClusterSnapshot
import dev.kiora.cluster.discovery.PeerRegistry
import dev.kiora.cluster.discovery.SessionState
import dev.kiora.cluster.handshake.CapabilityNegotiator
import dev.kiora.cluster.handshake.HandshakeEngine
import dev.kiora.cluster.model.*
import dev.kiora.cluster.routing.ClusterRouter
import dev.kiora.cluster.routing.SelectionPolicy
import dev.kiora.cluster.transport.ClusterTransport
import dev.kiora.cluster.transport.FrameSink
import dev.kiora.cluster.transport.PeerHandle
import dev.kiora.cluster.transport.SendResult
import dev.kiora.cluster.trust.OpenTrustPolicy
import dev.kiora.cluster.trust.TrustPolicy
import dev.kiora.cluster.wire.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/**
 * 端侧 Agent 集群的门面：发现 → 握手 → 协商 → 分派 → 回传。
 *
 * 单个节点当前绑定一个 ClusterTransport；需要 LAN + Nearby 双链路时，
 * 可在宿主层起两个节点并共享 PeerRegistry，或自行实现 CompositeTransport。
 */
class ClusterNode(
    private val localCard: AgentCard,
    private val transport: ClusterTransport,
    private val trustPolicy: TrustPolicy = OpenTrustPolicy,
    selectionPolicy: SelectionPolicy = dev.kiora.cluster.routing.BalancedSelectionPolicy,
    dispatcher: CoroutineDispatcher = Dispatchers.Default,
    private val negotiationLimits: CapabilityNegotiator.Limits = CapabilityNegotiator.Limits(),
) : FrameSink {

    private val localId: String = localCard.device.deviceId
    private val nodeScope = CoroutineScope(SupervisorJob() + dispatcher)
    private val registry = PeerRegistry()
    @Volatile private var currentCard: AgentCard = localCard
    private val engine = HandshakeEngine({ currentCard }, trustPolicy, registry, negotiationLimits)
    private val router = ClusterRouter(registry, selectionPolicy)

    private val _events = MutableSharedFlow<ClusterEvent>(extraBufferCapacity = 64)
    val events: SharedFlow<ClusterEvent> = _events.asSharedFlow()
    val peers: StateFlow<ClusterSnapshot> = registry.snapshot

    /** 当前生效的 Agent Card（updateCard 之后可见新值）。 */
    val card: AgentCard get() = currentCard
    private val cardLock = Any()

    private fun buildBeacon(card: AgentCard): Beacon = Beacon.fromCard(
        card,
        listOf(transport.localHint()),
        publishedAt = nowMillis(),
    )

    private val handlers = ConcurrentHashMap<String, suspend (ClusterTask) -> TaskResult>()
    private val staticExecutors = ConcurrentHashMap<String, suspend (ClusterTask) -> TaskResult>()
    private val pending = ConcurrentHashMap<String, CompletableDeferred<TaskResult>>()
    private val pendingHandles = ConcurrentHashMap<String, PeerHandle>()
    private val taskHandles = ConcurrentHashMap<String, PeerHandle>()
    private val jobs = ConcurrentHashMap<String, Job>()

    private val chunkAssembler = ChunkAssembler()
    private val started = AtomicBoolean(false)

    /**
     * 先于对端 Beacon 到达的 HELLO 帧暂存区（按设备）。Beacon 与 HELLO 由不同协程处理、没有先后保证；
     * 若直接交给引擎会判 PEER_GONE 互相拒绝，若在引擎里「等一等」又会让这帧 HELLO 排到本端
     * 自己发起并已完成的会话之后，把就绪的会话重新拉回 CARD_RECEIVED。按到达顺序回放才不会乱序。
     */
    private val pendingHello = ConcurrentHashMap<String, MutableList<Pair<PeerHandle, ClusterFrame>>>()

    fun start() {
        if (!started.compareAndSet(false, true)) return
        nodeScope.launch {
            runCatching { transport.start(currentCard, buildBeacon(currentCard), this@ClusterNode) }
                .onFailure { emitTransportError(it) }
        }
        nodeScope.launch { heartbeatLoop() }
        nodeScope.launch { pruneLoop() }
    }

    fun registerSkillHandler(skillId: String, handler: suspend (ClusterTask) -> TaskResult) {
        handlers[skillId] = handler
    }

    fun registerStaticExecutor(deviceId: String, executor: suspend (ClusterTask) -> TaskResult) {
        staticExecutors[deviceId] = executor
    }

    /**
     * 热更新本端 Agent Card 并重新广播摘要。cardVersion 必须严格递增（否则返回 false）；
     * deviceId 不可变更。此后 CARD_REQ 回新卡、Beacon 发新摘要，对端据 cardDigest 变化重新握手。
     */
    suspend fun updateCard(newCard: AgentCard): Boolean {
        if (newCard.device.deviceId != localId) return false
        synchronized(cardLock) {
            if (newCard.cardVersion <= currentCard.cardVersion) return false
            currentCard = newCard
        }
        transport.updateBeacon(buildBeacon(currentCard))
        return true
    }

    /**
     * 按 skill / MIME / 数据策略选点并分派任务，挂起等待结果。
     * 没有合格节点或超时都会返回 FAILED，不会阻塞等待设备上线。
     */
    suspend fun dispatch(requirement: TaskRequirement, draft: ClusterTaskDraft): TaskResult {
        val target = router.select(requirement)
            ?: return TaskResult.failed(Ids.short("t_"), "NO_CAPABLE_PEER")

        val peer = target.peer
        val taskId = Ids.short("t_")
        val task = ClusterTask(
            taskId = taskId,
            contextId = draft.contextId ?: Ids.short("ctx_"),
            skillId = draft.skillId,
            fromDeviceId = localId,
            parts = draft.parts,
            requirement = requirement,
            createdAt = nowMillis(),
        )

        val deferred = CompletableDeferred<TaskResult>()
        pending[taskId] = deferred
        registry.patch(peer.deviceId) { it.copy(inFlightTasks = it.inFlightTasks + 1) }

        val result = try {
            if (peer.static) {
                executeStatic(peer, task, requirement, deferred)
            } else {
                pendingHandles[taskId] = peer.handle
                send(
                    peer.handle,
                    frame(peer.sessionId ?: "", localId, FrameType.TASK_ASSIGN, to = peer.deviceId,
                        body = frameBody(TaskAssignBody(task, peer.agreed))),
                )
                awaitResult(taskId, requirement, deferred)
            }
        } finally {
            // 外部取消（CancellationException）或传输异常都必须走到这里，
            // 否则 inFlightTasks 只增不减，节点会逐渐「假忙」到 maxParallelTasks 而不再被选点。
            pending.remove(taskId)
            pendingHandles.remove(taskId)
            jobs.remove(taskId)
            registry.patch(peer.deviceId) {
                it.copy(inFlightTasks = (it.inFlightTasks - 1).coerceAtLeast(0))
            }
        }
        _events.tryEmit(
            ClusterEvent(
                kind = if (result.state == TaskState.COMPLETED) EventKind.TASK_COMPLETED else EventKind.TASK_FAILED,
                deviceId = peer.deviceId,
                taskId = taskId,
                message = result.summary(),
            )
        )
        return result
    }

    private suspend fun executeStatic(
        peer: dev.kiora.cluster.discovery.PeerState,
        task: ClusterTask,
        requirement: TaskRequirement,
        deferred: CompletableDeferred<TaskResult>,
    ): TaskResult {
        val executor = staticExecutors[peer.deviceId]
            ?: return TaskResult.failed(task.taskId, "NO_STATIC_EXECUTOR")
        val job = nodeScope.launch {
            val value = runCatching { executor(task) }
                .getOrElse { TaskResult.failed(task.taskId, it.message ?: "static executor error") }
            deferred.complete(value)
        }
        jobs[task.taskId] = job
        return awaitResult(task.taskId, requirement, deferred)
    }

    private suspend fun awaitResult(
        taskId: String,
        requirement: TaskRequirement,
        deferred: CompletableDeferred<TaskResult>,
    ): TaskResult {
        val value = withTimeoutOrNull(requirement.timeoutMillis) { deferred.await() }
            ?: TaskResult.failed(taskId, "TIMEOUT")
        if (value.message == "TIMEOUT") {
            pendingHandles[taskId]?.let { handle ->
                send(
                    handle,
                    frame("", localId, FrameType.TASK_CANCEL, to = handle.deviceId,
                        body = frameBody(TaskCancelBody(taskId, "timeout"))),
                )
            }
            jobs[taskId]?.cancel()
        }
        return value
    }

    /** 由发起方调用，向执行方传播取消。 */
    suspend fun cancel(taskId: String, reason: String = "canceled") {
        val handle = pendingHandles[taskId] ?: return
        send(
            handle,
            frame("", localId, FrameType.TASK_CANCEL, to = handle.deviceId,
                body = frameBody(TaskCancelBody(taskId, reason))),
        )
        pending[taskId]?.complete(TaskResult.canceled(taskId, reason))
    }

    /** 执行端上报进度；宿主在 skill handler 内按需调用。 */
    suspend fun reportProgress(taskId: String, progress: Float, message: String = "") {
        val handle = taskHandles[taskId] ?: return
        send(
            handle,
            frame("", localId, FrameType.TASK_PROGRESS, to = handle.deviceId,
                body = frameBody(TaskProgressBody(taskId, progress.coerceIn(0f, 1f), message))),
        )
    }

    fun stop() {
        transport.stop()
        nodeScope.cancel()
        pending.forEach { (taskId, deferred) ->
            if (!deferred.isCompleted) {
                deferred.complete(TaskResult.canceled(taskId, "node stopped"))
            }
        }
        pending.clear()
        jobs.clear()
    }

    // ---------------- FrameSink ----------------

    override fun onBeacon(beacon: Beacon, handle: PeerHandle) {
        nodeScope.launch {
            runCatching {
                if (beacon.deviceId == localId) return@launch
                if (transport.connect(handle)) {
                    execute(engine.onBeacon(beacon, handle))
                    drainPendingHello(beacon.deviceId)
                }
            }.onFailure { emitTransportError(it) }
        }
    }

    override fun onFrame(handle: PeerHandle, incoming: ClusterFrame) {
        nodeScope.launch {
            runCatching {
                val full = feedChunk(incoming) ?: return@launch
                if (full.to != null && full.to != localId) return@launch
                if (full.type == FrameType.HELLO && registry.find(handle.deviceId) == null) {
                    val parked = synchronized(pendingHello) {
                        val list = pendingHello.getOrPut(handle.deviceId) { mutableListOf() }
                        list.add(handle to full)
                        list.size == 1
                    }
                    if (parked) {
                        // 兜底：Beacon 始终不来（例如只有直连链路）时按原流程交给引擎，回 PEER_GONE 让对端重广播
                        nodeScope.launch {
                            delay(HELLO_PARK_TIMEOUT_MS)
                            drainPendingHello(handle.deviceId)
                        }
                    }
                    return@launch
                }
                if (isTaskFrame(full.type)) {
                    handleTaskFrame(handle, full)
                } else {
                    execute(engine.onFrame(handle, full))
                }
            }.onFailure { emitTransportError(it) }
        }
    }

    /** Beacon 落表（或超时）后，把暂存的 HELLO 按到达顺序交给引擎。 */
    private suspend fun drainPendingHello(deviceId: String) {
        val list = synchronized(pendingHello) { pendingHello.remove(deviceId) } ?: return
        for ((handle, frame) in list) execute(engine.onFrame(handle, frame))
    }

    override fun onPeerGone(deviceId: String, reason: String) {
        synchronized(pendingHello) { pendingHello.remove(deviceId) }
        nodeScope.launch {
            registry.remove(deviceId)
            _events.tryEmit(ClusterEvent(EventKind.PEER_LOST, deviceId = deviceId, message = reason))
        }
    }

    // ---------------- 内部 ----------------

    private suspend fun execute(actions: List<HandshakeEngine.Action>) {
        for (action in actions) {
            when (action) {
                is HandshakeEngine.Action.Send -> send(action.handle, action.frame)
                is HandshakeEngine.Action.Emit -> _events.tryEmit(action.event)
                HandshakeEngine.Action.Rebroadcast -> transport.updateBeacon(buildBeacon(currentCard))
            }
        }
    }

    private suspend fun send(handle: PeerHandle, f: ClusterFrame) {
        for (part in ChunkedFrames.split(f, transport.maxFrameBytes)) {
            when (val result = transport.send(handle, part)) {
                is SendResult.Ok -> Unit
                is SendResult.Failed -> {
                    _events.tryEmit(
                        ClusterEvent(
                            EventKind.TRANSPORT_ERROR,
                            deviceId = handle.deviceId,
                            message = result.reason,
                        )
                    )
                    return
                }
            }
        }
    }

    private fun feedChunk(f: ClusterFrame): ClusterFrame? = chunkAssembler.feed(f)

    private fun isTaskFrame(type: FrameType): Boolean = when (type) {
        FrameType.TASK_ASSIGN, FrameType.TASK_ACCEPT, FrameType.TASK_PROGRESS,
        FrameType.TASK_RESULT, FrameType.TASK_ERROR, FrameType.TASK_CANCEL -> true
        else -> false
    }

    private suspend fun handleTaskFrame(handle: PeerHandle, f: ClusterFrame) {
        when (f.type) {
            FrameType.TASK_ASSIGN -> onTaskAssign(handle, f)
            FrameType.TASK_ACCEPT -> {
                val body: TaskAcceptBody = f.bodyAs()
                _events.tryEmit(ClusterEvent(EventKind.TASK_ACCEPTED, deviceId = f.from, taskId = body.taskId))
            }
            FrameType.TASK_PROGRESS -> {
                val body: TaskProgressBody = f.bodyAs()
                _events.tryEmit(
                    ClusterEvent(EventKind.TASK_PROGRESS, deviceId = f.from, taskId = body.taskId,
                        message = "${(body.progress * 100).toInt()}% ${body.message}")
                )
            }
            FrameType.TASK_RESULT -> {
                val body: TaskResultBody = f.bodyAs()
                pending[body.result.taskId]?.complete(body.result)
            }
            FrameType.TASK_ERROR -> {
                val body: TaskErrorBody = f.bodyAs()
                pending[body.taskId]?.complete(TaskResult.failed(body.taskId, "${body.code}: ${body.message}"))
            }
            FrameType.TASK_CANCEL -> {
                val body: TaskCancelBody = f.bodyAs()
                jobs[body.taskId]?.cancel()
                pending[body.taskId]?.complete(TaskResult.canceled(body.taskId, body.reason))
            }
            else -> Unit
        }
    }

    private suspend fun onTaskAssign(handle: PeerHandle, f: ClusterFrame) {
        val body: TaskAssignBody = f.bodyAs()
        val task = body.task
        val handler = handlers[task.skillId]
        if (handler == null) {
            send(
                handle,
                frame(f.session, localId, FrameType.TASK_ERROR, to = f.from,
                    body = frameBody(TaskErrorBody(task.taskId, "NO_SKILL_HANDLER", task.skillId))),
            )
            return
        }
        if (body.agreed?.supports(
                task.skillId,
                task.requirement.inputModes,
                task.requirement.dataPolicy,
            ) == false
        ) {
            send(
                handle,
                frame(f.session, localId, FrameType.TASK_ERROR, to = f.from,
                    body = frameBody(TaskErrorBody(task.taskId, "POLICY_VIOLATION", "outside agreed capabilities"))),
            )
            return
        }

        taskHandles[task.taskId] = handle
        send(
            handle,
            frame(f.session, localId, FrameType.TASK_ACCEPT, to = f.from,
                body = frameBody(TaskAcceptBody(task.taskId))),
        )
        val startedAt = nowMillis()
        val job = nodeScope.launch {
            val result = try {
                handler(task)
            } catch (_: CancellationException) {
                TaskResult.canceled(task.taskId, "canceled by origin")
            } catch (e: Exception) {
                TaskResult.failed(task.taskId, e.message ?: "handler error")
            }
            val withUsage = result.copy(
                usage = result.usage ?: TaskUsage(
                    elapsedMillis = nowMillis() - startedAt,
                    executorDeviceId = localId,
                ),
            )
            send(
                handle,
                frame(f.session, localId, FrameType.TASK_RESULT, to = f.from,
                    body = frameBody(TaskResultBody(withUsage))),
            )
            taskHandles.remove(task.taskId)
            jobs.remove(task.taskId)
        }
        jobs[task.taskId] = job
    }

    private suspend fun heartbeatLoop() {
        while (nodeScope.isActive) {
            delay(currentCard.cluster.heartbeatMillis.coerceAtLeast(3_000))
            val body = HeartbeatBody(
                load = currentCard.device.load,
                batteryPct = currentCard.device.batteryPct,
                charging = currentCard.device.charging,
            )
            registry.readyPeers().filterNot { it.static }.forEach { peer ->
                send(
                    peer.handle,
                    frame(peer.sessionId ?: "", localId, FrameType.HEARTBEAT, to = peer.deviceId,
                        body = frameBody(body)),
                )
            }
        }
    }

    private suspend fun pruneLoop() {
        while (nodeScope.isActive) {
            delay(5_000)
            registry.prune().forEach { deviceId ->
                _events.tryEmit(ClusterEvent(EventKind.PEER_LOST, deviceId = deviceId, message = "lease expired"))
            }
        }
    }

    private companion object {
        /** 等待对端 Beacon 落表的上限；超过后仍按 PEER_GONE 流程处理。 */
        const val HELLO_PARK_TIMEOUT_MS = 1_000L
    }

    private fun emitTransportError(error: Throwable) {
        _events.tryEmit(
            ClusterEvent(
                EventKind.TRANSPORT_ERROR,
                deviceId = null,
                message = error.message ?: error::class.simpleName.orEmpty(),
            )
        )
    }
}


/**
 * 分片重组缓冲：按 chunkId 聚合，收齐即组装；丢片 / 乱序的残片不能常驻内存。
 * 超过 [maxAgeMillis] 未收齐的 chunkId 整体丢弃，同时限制并发 chunkId 数量，
 * 避免对端持续发送永不完整的分片把内存吃光。
 */
class ChunkAssembler(
    private val maxAgeMillis: Long = 30_000,
    private val maxPendingChunks: Int = 256,
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private class Pending(val frames: MutableList<ClusterFrame>, val firstSeen: Long)

    private val lock = Any()
    private val pending = HashMap<String, Pending>()

    /** 喂入一帧；返回组装完成的整帧，尚不完整 / 已丢弃时返回 null。 */
    fun feed(f: ClusterFrame): ClusterFrame? {
        val info = f.chunk ?: return f
        synchronized(lock) {
            evictExpired()
            val slot = pending.getOrPut(info.id) { Pending(mutableListOf(), clock()) }
            if (slot.frames.none { it.chunk?.index == info.index }) slot.frames.add(f)
            try {
                if (slot.frames.size < info.total) return null
                pending.remove(info.id)
                return ChunkedFrames.assemble(slot.frames.toList())
            } finally {
                // 新 chunkId 入队后可能超限：淘汰最旧的其它 chunkId（当前 chunk 保留）
                while (pending.size > maxPendingChunks) {
                    val oldest = pending.entries.minByOrNull { it.value.firstSeen } ?: break
                    pending.remove(oldest.key)
                }
            }
        }
    }

    /** 当前未收齐的 chunkId 数量（诊断 / 测试用）。 */
    fun pendingCount(): Int = synchronized(lock) { pending.size }

    private fun evictExpired() {
        val now = clock()
        pending.entries.removeAll { now - it.value.firstSeen > maxAgeMillis }
        while (pending.size > maxPendingChunks) {
            val oldest = pending.entries.minByOrNull { it.value.firstSeen } ?: break
            pending.remove(oldest.key)
        }
    }
}
