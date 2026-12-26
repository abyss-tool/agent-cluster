package dev.kiora.cluster.handshake

import dev.kiora.cluster.discovery.PeerRegistry
import dev.kiora.cluster.discovery.SessionState
import dev.kiora.cluster.model.*
import dev.kiora.cluster.trust.TrustPolicy
import dev.kiora.cluster.transport.PeerHandle
import dev.kiora.cluster.wire.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.*

/** 纯逻辑状态机：不碰 IO，产出 Send / Emit 动作交给 ClusterNode 执行。 */
class HandshakeEngine(
    /** 读当前卡片而不是构造期快照：ClusterNode.updateCard() 之后 CARD_REQ / Beacon 摘要才会一致。 */
    private val cardProvider: () -> AgentCard,
    private val trustPolicy: TrustPolicy,
    private val registry: PeerRegistry,
    private val limits: CapabilityNegotiator.Limits = CapabilityNegotiator.Limits(),
) {
    private val localCard: AgentCard get() = cardProvider()
    private val localId: String get() = localCard.device.deviceId

    /**
     * 握手状态机的串行化锁。Beacon 与帧由 ClusterNode 在不同协程里投递，引擎里每个入口都是
     * 「读状态 → 决策 → 写状态」的多步操作；不加锁时两段操作会交错（例如对端刚以 nonce=null
     * 落表、本端就响应了它的 HELLO，随后另一段又把状态覆盖回 DISCOVERED）。
     */
    private val lock = kotlinx.coroutines.sync.Mutex()

    sealed interface Action {
        data class Send(val handle: PeerHandle, val frame: ClusterFrame) : Action
        data class Emit(val event: ClusterEvent) : Action
        /** 让传输层立刻重新广播本端 Beacon：对端回 PEER_GONE 说明它还没看到本端。 */
        object Rebroadcast : Action
    }

    /** 发现（或卡片变更）后由本端发起 HELLO。 */
    suspend fun onBeacon(beacon: Beacon, handle: PeerHandle): List<Action> = lock.withLock {
        onBeaconLocked(beacon, handle)
    }

    private suspend fun onBeaconLocked(beacon: Beacon, handle: PeerHandle): List<Action> {
        if (beacon.deviceId == localId) return emptyList()
        if (beacon.clusterId != localCard.cluster.clusterId) return emptyList()
        if (PROTOCOL_VERSION !in beacon.protocolVersions) return emptyList()

        val changed = registry.onBeacon(beacon, handle)
        val peer = registry.find(beacon.deviceId) ?: return emptyList()
        if (!changed && peer.state == SessionState.READY) return emptyList()
        if (peer.state == SessionState.NEGOTIATING || peer.state == SessionState.CARD_RECEIVED) {
            return emptyList()
        }
        if (!changed && peer.state == SessionState.DISCOVERED &&
            peer.nonce != null && peer.sessionId != null
        ) {
            // 周期 Beacon 落在在途握手上：沿用同一 session + nonce 重发 HELLO（幂等），
            // 绝不重新生成 nonce —— 否则迟到的 HELLO_ACK 会因 nonce 不匹配被 REJECT，握手反复震荡。
            // 已收到 ACK（peerNonce 非空）就不再重发，后续帧由对端按状态机推进。
            if (peer.peerNonce != null) return emptyList()
            val nonce = peer.nonce!!
            val session = peer.sessionId!!
            return listOf(
                Action.Send(
                    handle,
                    frame(session, localId, FrameType.HELLO, to = beacon.deviceId,
                        body = frameBody(
                            HelloBody(
                                nonce = nonce,
                                protocolVersions = localCard.capabilities.protocolVersions,
                                cipherSuites = localCard.capabilities.cipherSuites,
                                proof = trustPolicy.proof(localCard, nonce),
                                targetCardDigest = beacon.cardDigest,
                            ),
                        ),
                    ),
                ),
            )
        }

        val nonce = Ids.new()
        val session = Ids.short("s_")
        val localDigest = localCard.digest()
        registry.patch(beacon.deviceId) {
            it.copy(
                state = SessionState.DISCOVERED,
                sessionId = session,
                nonce = nonce,
                peerNonce = null,
                sessionLocalDigest = localDigest,
            )
        }
        val hello = HelloBody(
            nonce = nonce,
            protocolVersions = localCard.capabilities.protocolVersions,
            cipherSuites = localCard.capabilities.cipherSuites,
            proof = trustPolicy.proof(localCard, nonce),
            targetCardDigest = beacon.cardDigest,
        )
        return listOf(
            Action.Send(
                handle,
                frame(session, localId, FrameType.HELLO, to = beacon.deviceId, body = frameBody(hello)),
            )
        )
    }

    suspend fun onFrame(handle: PeerHandle, received: ClusterFrame): List<Action> = lock.withLock {
        onFrameLocked(handle, received)
    }

    private suspend fun onFrameLocked(handle: PeerHandle, received: ClusterFrame): List<Action> {
        if (received.v != PROTOCOL_VERSION) {
            return reject(handle, received.session, RejectCode.NO_COMMON_VERSION, "frame v=${received.v}")
        }
        if (received.to != null && received.to != localId) return emptyList()
        val peerId = handle.deviceId

        return when (received.type) {
            FrameType.HELLO -> onHello(handle, received)
            FrameType.HELLO_ACK -> onHelloAck(handle, received)
            FrameType.CARD_REQ -> onCardReq(handle, received)
            FrameType.CARD_RES -> onCardRes(handle, received)
            FrameType.NEGOTIATE -> onNegotiate(handle, received)
            FrameType.NEGOTIATE_ACK -> onNegotiateAck(handle, received)
            FrameType.READY -> onReady(handle, received)
            FrameType.REJECT -> onReject(handle, received)
            FrameType.HEARTBEAT -> onHeartbeat(handle, received)
            FrameType.BYE -> onBye(handle, received)
            else -> emptyList() // TASK_* 由 ClusterNode 处理
        }
    }

    private suspend fun onHello(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val hello: HelloBody = f.bodyAs()
        // 对端尚未落表：由 ClusterNode 负责把「先于 Beacon 到达的 HELLO」按序暂存（见 pendingHello），
        // 这里只在它确实不认识本端时回 PEER_GONE，触发对方重广播。
        val peer = registry.find(handle.deviceId)
            ?: return reject(handle, f.session, RejectCode.PEER_GONE, "unknown peer")
        // 同一 nonce 的 HELLO 再次出现（本端已回过 ACK：对端 ACK 丢失、或周期 Beacon 触发重发）：
        // 原样再 ACK 一次，绝不改 session / 状态。必须排在 rememberNonce 之前 ——
        // 同 nonce 第二次出现会被判成重放，而 REJECT 会把已就绪的会话打成 CLOSED。
        if (peer.nonce == hello.nonce && peer.peerNonce != null) {
            val peerNonce = peer.peerNonce!!
            return listOf(
                Action.Send(
                    handle,
                    frame(f.session, localId, FrameType.HELLO_ACK, to = handle.deviceId,
                        body = frameBody(
                            HelloAckBody(nonce = hello.nonce, peerNonce = peerNonce,
                                proof = trustPolicy.proof(localCard, peerNonce)),
                        ),
                    ),
                ),
            )
        }
        // 已有会话在进行或已就绪时，只有对端看到的本端卡片与当前会话所依据的卡片不同（本端真的
        // updateCard 了）才接受重新握手；否则这是一次已被取代的旧尝试（例如对端更早发出、
        // 本端却更晚才处理到的 HELLO），必须忽略，否则会把就绪的会话拉回 CARD_RECEIVED。
        if (peer.state != SessionState.DISCOVERED && peer.state != SessionState.CLOSED &&
            hello.targetCardDigest != null && peer.sessionLocalDigest != null &&
            hello.targetCardDigest == peer.sessionLocalDigest
        ) {
            return emptyList()
        }
        if (peer.beacon.clusterId != localCard.cluster.clusterId) {
            return reject(handle, f.session, RejectCode.CLUSTER_MISMATCH, "clusterId mismatch")
        }
        // Glare：双方都收到对方 Beacon 并各自发起 HELLO。
        // 约定 nonce 字典序较小者让位（不再响应对方 HELLO，自己的 HELLO 会被对方 ACK），
        // 较大者作为响应方处理对方的 HELLO。两侧用同一规则比较，恰好一侧让位。
        if (peer.nonce != null && peer.state == SessionState.DISCOVERED &&
            peer.nonce!! < hello.nonce
        ) {
            return emptyList()
        }
        if (!registry.rememberNonce(hello.nonce)) {
            return reject(handle, f.session, RejectCode.REPLAY_DETECTED, "nonce replayed")
        }
        trustPolicy.verifyProof(hello.proof, hello.nonce)?.let {
            return reject(handle, f.session, it, "authentication failed")
        }
        val peerNonce = Ids.new()
        registry.patch(handle.deviceId) {
            it.copy(
                sessionId = f.session,
                nonce = hello.nonce,
                peerNonce = peerNonce,
                state = SessionState.CARD_RECEIVED,
                sessionLocalDigest = localCard.digest(),
                lastSeen = nowMillis(),
            )
        }
        val ack = HelloAckBody(
            nonce = hello.nonce,
            peerNonce = peerNonce,
            proof = trustPolicy.proof(localCard, peerNonce),
        )
        return listOf(
            Action.Send(
                handle,
                frame(f.session, localId, FrameType.HELLO_ACK, to = handle.deviceId, body = frameBody(ack)),
            )
        )
    }

    private suspend fun onHelloAck(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val ack: HelloAckBody = f.bodyAs()
        val peer = registry.find(handle.deviceId)
            ?: return reject(handle, f.session, RejectCode.PEER_GONE, "unknown peer")
        if (peer.peerNonce != null) return emptyList() // 重复 ACK：已推进，忽略
        if (ack.nonce != peer.nonce) {
            return reject(handle, f.session, RejectCode.PROTOCOL_ERROR, "hello nonce mismatch")
        }
        trustPolicy.verifyProof(ack.proof, ack.peerNonce)?.let {
            return reject(handle, f.session, it, "authentication failed")
        }
        registry.patch(handle.deviceId) { it.copy(peerNonce = ack.peerNonce) }
        return listOf(
            Action.Send(
                handle,
                frame(f.session, localId, FrameType.CARD_REQ, to = handle.deviceId,
                    body = frameBody(CardReqBody(peer.beacon.cardVersion))),
            )
        )
    }

    private fun onCardReq(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val res = CardResBody(card = frameBody(localCard), cardDigest = localCard.digest())
        return listOf(
            Action.Send(
                handle,
                frame(f.session, localId, FrameType.CARD_RES, to = handle.deviceId, body = frameBody(res)),
            )
        )
    }

    private suspend fun onCardRes(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val res: CardResBody = f.bodyAs()
        val peer = registry.find(handle.deviceId)
            ?: return reject(handle, f.session, RejectCode.PEER_GONE, "unknown peer")
        if (peer.beacon.cardDigest != res.cardDigest) {
            return reject(handle, f.session, RejectCode.CARD_DIGEST_MISMATCH, "beacon digest differs")
        }
        val remote = try {
            clusterJson.decodeFromJsonElement<AgentCard>(res.card)
        } catch (_: Exception) {
            return reject(handle, f.session, RejectCode.PROTOCOL_ERROR, "bad agent card json")
        }
        trustPolicy.verifyCard(remote, res.cardDigest)?.let {
            return reject(handle, f.session, it, "agent card verification failed")
        }
        registry.patch(handle.deviceId) {
            it.copy(card = remote, state = SessionState.CARD_RECEIVED, lastSeen = nowMillis())
        }
        val proposal = NegotiationProposal.from(localCard, remote)
        return listOf(
            Action.Send(
                handle,
                frame(f.session, localId, FrameType.NEGOTIATE, to = handle.deviceId,
                    body = frameBody(NegotiateBody(proposal))),
            )
        )
    }

    private suspend fun onNegotiate(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val body: NegotiateBody = f.bodyAs()
        return when (val outcome = CapabilityNegotiator.negotiate(localCard, body.proposal, limits)) {
            is CapabilityNegotiator.Outcome.Rejected ->
                reject(handle, f.session, outcome.code, outcome.reason)
            is CapabilityNegotiator.Outcome.Agreed -> {
                // 响应方的路由视图 = 对端（发起方）能承接的能力；回给发起方的是本端能承接的能力
                registry.patch(handle.deviceId) {
                    it.copy(
                        state = SessionState.NEGOTIATING,
                        agreed = CapabilityNegotiator.mirror(body.proposal, outcome.agreed),
                        lastSeen = nowMillis(),
                    )
                }
                listOf(
                    Action.Send(
                        handle,
                        frame(f.session, localId, FrameType.NEGOTIATE_ACK, to = handle.deviceId,
                            body = frameBody(NegotiateAckBody(outcome.agreed))),
                    )
                )
            }
        }
    }

    private suspend fun onNegotiateAck(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val ack: NegotiateAckBody = f.bodyAs()
        registry.patch(handle.deviceId) {
            it.copy(
                state = SessionState.READY,
                agreed = ack.agreed,
                leaseUntil = nowMillis() + ack.agreed.leaseMillis,
                lastSeen = nowMillis(),
            )
        }
        return listOf(
            Action.Send(
                handle,
                frame(f.session, localId, FrameType.READY, to = handle.deviceId,
                    body = frameBody(ReadyBody(ack.agreed.leaseMillis, ack.agreed))),
            ),
            Action.Emit(ClusterEvent(EventKind.PEER_READY, deviceId = handle.deviceId)),
        )
    }

    private suspend fun onReady(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val ready: ReadyBody = f.bodyAs()
        registry.patch(handle.deviceId) {
            it.copy(
                state = SessionState.READY,
                // 响应方已按 mirror 存好自己的视图，READY 里带回的是同一份「执行方能力」，不覆盖
                agreed = it.agreed ?: ready.agreed,
                leaseUntil = nowMillis() + ready.leaseMillis,
                lastSeen = nowMillis(),
            )
        }
        return emptyList()
    }

    private suspend fun onReject(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val body: RejectBody = f.bodyAs()
        registry.patch(handle.deviceId) { it.copy(state = SessionState.CLOSED, leaseUntil = 0L) }
        val actions = mutableListOf<Action>(
            Action.Emit(
                ClusterEvent(
                    EventKind.HANDSHAKE_FAILED,
                    deviceId = handle.deviceId,
                    message = "${body.code}: ${body.reason}",
                )
            ),
        )
        // 对端不认识本端（它的 Beacon 还没到）：立即重广播，让它发现本端并发起 HELLO；
        // 本端已置 CLOSED，收到它的 HELLO 会按响应方重新走完握手。
        if (body.code == RejectCode.PEER_GONE) actions += Action.Rebroadcast
        return actions
    }

    private suspend fun onHeartbeat(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val body: HeartbeatBody = f.bodyAs()
        registry.touch(handle.deviceId, body.load, body.batteryPct, body.charging)
        registry.patch(handle.deviceId) {
            it.copy(leaseUntil = nowMillis() + (it.agreed?.leaseMillis ?: localCard.cluster.leaseMillis))
        }
        return emptyList()
    }

    private suspend fun onBye(handle: PeerHandle, f: ClusterFrame): List<Action> {
        val body: ByeBody = f.bodyAs()
        registry.remove(handle.deviceId)
        return listOf(
            Action.Emit(ClusterEvent(EventKind.PEER_LOST, deviceId = handle.deviceId, message = body.reason))
        )
    }

    private suspend fun reject(
        handle: PeerHandle,
        session: String,
        code: RejectCode,
        reason: String,
    ): List<Action> {
        registry.patch(handle.deviceId) { it.copy(state = SessionState.CLOSED, leaseUntil = 0L) }
        return listOf(
            Action.Send(
                handle,
                frame(session, localId, FrameType.REJECT, to = handle.deviceId,
                    body = frameBody(RejectBody(code, reason))),
            ),
            Action.Emit(
                ClusterEvent(
                    EventKind.HANDSHAKE_FAILED,
                    deviceId = handle.deviceId,
                    message = "$code: $reason",
                )
            )
        )
    }
}
