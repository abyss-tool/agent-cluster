package dev.kiora.cluster.wire

import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.*
import java.util.Base64

/**
 * 把任意 ClusterFrame 拆成可放进 UDP/Nearby BYTES 的小帧。
 * 整帧先序列化为 UTF-8 JSON，再 Base64 成 ASCII，按字符切片——
 * 这样不会出现切在 multi-byte 字符中间的问题。
 * 分片不重传：丢片即整帧作废，由 TaskDispatcher 超时重试。
 */
object ChunkedFrames {

    fun split(frame: ClusterFrame, maxFrameBytes: Int): List<ClusterFrame> {
        val clean = frame.copy(chunk = null)
        val raw = clusterJson.encodeToString(clean)
        val encoded = Base64.getEncoder().encodeToString(raw.toByteArray(Charsets.UTF_8))
        // 给信封的 JSON 键、nonce、chunk 元数据留出余量
        val budget = (maxFrameBytes - 512).coerceAtLeast(512)
        if (encoded.length <= budget) return listOf(clean)

        val pieces = encoded.chunked(budget)
        val chunkId = Ids.new()
        return pieces.mapIndexed { index, piece ->
            ClusterFrame(
                v = clean.v,
                id = Ids.new(),
                session = clean.session,
                from = clean.from,
                to = clean.to,
                type = clean.type,
                ts = clean.ts,
                nonce = clean.nonce,
                body = buildJsonObject { put("data", piece) },
                chunk = ChunkInfo(chunkId, index, pieces.size),
            )
        }
    }

    /** frames 必须来自同一个 chunkId 且已收齐；否则返回 null。 */
    fun assemble(frames: List<ClusterFrame>): ClusterFrame? {
        if (frames.isEmpty()) return null
        val first = frames.first()
        val info = first.chunk ?: return first
        if (frames.size != info.total) return null
        if (frames.any { it.chunk?.id != info.id || it.chunk?.total != info.total }) return null

        val ordered = frames.sortedBy { it.chunk!!.index }
        if (ordered.indices.any { i -> ordered[i].chunk!!.index != i }) return null

        val encoded = StringBuilder()
        for (part in ordered) {
            val data = part.body["data"]?.jsonPrimitive?.content ?: return null
            encoded.append(data)
        }
        return try {
            val raw = String(Base64.getDecoder().decode(encoded.toString()), Charsets.UTF_8)
            clusterJson.decodeFromString<ClusterFrame>(raw)
        } catch (_: Exception) {
            null
        }
    }
}
