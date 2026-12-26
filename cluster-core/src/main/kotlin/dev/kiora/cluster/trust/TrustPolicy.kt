package dev.kiora.cluster.trust

import dev.kiora.cluster.model.AgentCard
import dev.kiora.cluster.model.digest
import dev.kiora.cluster.wire.RejectCode
import java.security.MessageDigest

/** 握手认证与卡片完整性校验。集群 ID、nonce 新鲜度由 HandshakeEngine / PeerRegistry 负责。 */
interface TrustPolicy {
    /** 以 baseNonce 为材料生成证明，用于 HELLO 与 HELLO_ACK。 */
    fun proof(local: AgentCard, nonce: String): String

    /** 校验对端证明；返回 null 表示通过。 */
    fun verifyProof(proof: String, baseNonce: String): RejectCode?

    fun verifyCard(card: AgentCard, expectedDigest: String): RejectCode?
}

abstract class BaseTrustPolicy : TrustPolicy {
    override fun verifyCard(card: AgentCard, expectedDigest: String): RejectCode? =
        if (card.digest() == expectedDigest) null else RejectCode.CARD_DIGEST_MISMATCH
}

/** 演示用：不做认证。生产环境禁止使用。 */
object OpenTrustPolicy : BaseTrustPolicy() {
    override fun proof(local: AgentCard, nonce: String): String = ""
    override fun verifyProof(proof: String, baseNonce: String): RejectCode? = null
}

/**
 * 共享 PIN：proof = sha256(pin + ":" + baseNonce)。
 * 若把 Nearby 的 authenticationToken 作为 PIN，可实现「用户比对一次 = 集群握手认证」。
 */
class PinTrustPolicy(private val pin: String) : BaseTrustPolicy() {
    override fun proof(local: AgentCard, nonce: String): String = sha256("$pin:$nonce")
    override fun verifyProof(proof: String, baseNonce: String): RejectCode? =
        if (proof == sha256("$pin:$baseNonce")) null else RejectCode.AUTH_FAILED
}

/** 由宿主注入自定义校验（签名、mTLS 凭据、设备白名单等）。 */
class DelegatingTrustPolicy(
    private val proofFn: (AgentCard, String) -> String = { _, _ -> "" },
    private val verifyFn: (String, String) -> RejectCode? = { _, _ -> null },
    private val cardFn: (AgentCard, String) -> RejectCode? = { _, _ -> null },
) : TrustPolicy {
    override fun proof(local: AgentCard, nonce: String): String = proofFn(local, nonce)
    override fun verifyProof(proof: String, baseNonce: String): RejectCode? = verifyFn(proof, baseNonce)
    override fun verifyCard(card: AgentCard, expectedDigest: String): RejectCode? =
        cardFn(card, expectedDigest)
}

private fun sha256(input: String): String {
    val hash = MessageDigest.getInstance("SHA-256").digest(input.toByteArray(Charsets.UTF_8))
    return hash.joinToString("") { "%02x".format(it.toInt() and 0xff) }
}
