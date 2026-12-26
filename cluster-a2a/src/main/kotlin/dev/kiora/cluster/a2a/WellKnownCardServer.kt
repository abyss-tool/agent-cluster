package dev.kiora.cluster.a2a

import dev.kiora.cluster.ClusterNode
import dev.kiora.cluster.model.*
import dev.kiora.cluster.wire.Ids
import dev.kiora.cluster.wire.clusterJson
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.*
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

/** ClusterTask/TaskResult 与 A2A Message/Task 之间的最小映射。 */
private val threadSeq = AtomicInteger()

object A2aTaskAdapter {

    fun toClusterParts(array: JsonArray): List<TaskPart> = array.mapNotNull { element ->
        val obj = element.jsonObject
        when {
            "text" in obj -> TaskPart.Text(obj.getValue("text").jsonPrimitive.content)
            "data" in obj -> TaskPart.Data(obj.getValue("data").jsonObject)
            "file" in obj -> {
                val file = obj.getValue("file").jsonObject
                val name = file["name"]?.jsonPrimitive?.content ?: "attachment"
                val mime = file["mimeType"]?.jsonPrimitive?.content ?: "application/octet-stream"
                val bytes = file["bytes"]?.jsonPrimitive?.content
                val uri = file["uri"]?.jsonPrimitive?.content
                when {
                    bytes != null -> TaskPart.FileInline(name, mime, bytes, bytes.length.toLong())
                    uri != null -> TaskPart.FileRef(name, mime, uri, 0L)
                    else -> null
                }
            }
            else -> null
        }
    }

    fun partToA2a(part: TaskPart): JsonObject = buildJsonObject {
        when (part) {
            is TaskPart.Text -> put("text", part.text)
            is TaskPart.Data -> put("data", part.data)
            is TaskPart.FileInline -> putJsonObject("file") {
                put("name", part.name)
                put("mimeType", part.mime)
                put("bytes", part.base64)
            }
            is TaskPart.FileRef -> putJsonObject("file") {
                put("name", part.name)
                put("mimeType", part.mime)
                put("uri", part.uri)
            }
        }
    }

    fun stateName(state: TaskState): String = when (state) {
        TaskState.SUBMITTED -> "submitted"
        TaskState.WORKING -> "working"
        TaskState.COMPLETED -> "completed"
        TaskState.FAILED -> "failed"
        TaskState.CANCELED -> "canceled"
        TaskState.INPUT_REQUIRED -> "input-required"
        TaskState.AUTH_REQUIRED -> "auth-required"
    }

    fun toA2aTask(contextId: String, result: TaskResult): JsonObject = buildJsonObject {
        put("id", result.taskId)
        put("contextId", contextId)
        putJsonObject("status") {
            put("state", stateName(result.state))
            if (result.message.isNotEmpty()) {
                putJsonObject("message") {
                    put("role", "agent")
                    putJsonArray("parts") {
                        addJsonObject { put("text", result.message) }
                    }
                }
            }
        }
        putJsonArray("artifacts") {
            result.artifacts.forEach { artifact ->
                addJsonObject {
                    put("artifactId", Ids.short("art_"))
                    put("name", artifact.name)
                    put("mimeType", artifact.mime)
                    putJsonArray("parts") {
                        artifact.parts.forEach { p -> add(partToA2a(p)) }
                    }
                }
            }
        }
    }
}

/**
 * 极简 A2A 1.x 端点（JSON-RPC 2.0 绑定）：
 *  GET  /.well-known/agent-card.json  → Agent Card
 *  POST /                            → JSON-RPC message/send（1.x）/ tasks/send（0.x 兼容），同步等待集群任务完成
 *
 * 用 java.net.ServerSocket 手写最小 HTTP/1.1，而不是 com.sun.net.httpserver ——
 * 后者属于 JDK 模块 jdk.httpserver，Android 运行时没有它，真机直接 ClassNotFound。
 * 本类因此可在手机 / 车机 / 桌面节点上运行。未实现 SSE / push notification / tasks/get / tasks/cancel。
 */
class WellKnownCardServer(
    private val publisher: A2aCardPublisher,
    private val node: ClusterNode,
    private val port: Int = 8765,
    private val maxBodyBytes: Int = 4 * 1024 * 1024,
) {
    private var server: ServerSocket? = null
    private var pool: ExecutorService? = null

    /** 实际监听端口（port=0 时由系统分配，start 后读取）。 */
    val boundPort: Int get() = server?.localPort ?: -1

    fun start() {
        val socket = ServerSocket()
        socket.reuseAddress = true
        socket.bind(InetSocketAddress("0.0.0.0", port), 16)
        val threads = Executors.newFixedThreadPool(4) { r ->
            Thread(r, "kiora-a2a-${threadSeq.incrementAndGet()}").apply { isDaemon = true }
        }
        server = socket
        pool = threads
        threads.execute { acceptLoop(socket, threads) }
    }

    fun stop() {
        runCatching { server?.close() }
        pool?.shutdownNow()
        server = null
        pool = null
    }

    private fun acceptLoop(socket: ServerSocket, pool: ExecutorService) {
        while (!socket.isClosed) {
            val client = runCatching { socket.accept() }.getOrNull() ?: break
            pool.execute { runCatching { serve(client) }.onFailure { runCatching { client.close() } } }
        }
    }

    private fun serve(client: Socket) {
        client.use { sock ->
            sock.soTimeout = 15_000
            val input = BufferedInputStream(sock.getInputStream())
            val output = BufferedOutputStream(sock.getOutputStream())
            // 仅处理一次请求即关闭（Connection: close），避免为 keep-alive 维护解析状态
            val requestLine = readLine(input) ?: return
            val parts = requestLine.split(" ")
            if (parts.size < 2) {
                writeResponse(output, 400, """{"error":"bad request line"}""")
                return
            }
            val method = parts[0]
            val rawPath = parts[1]
            val path = rawPath.substringBefore('?').let { java.net.URLDecoder.decode(it, "UTF-8") }

            var contentLength = 0
            while (true) {
                val line = readLine(input) ?: break
                if (line.isEmpty()) break
                val idx = line.indexOf(':')
                if (idx <= 0) continue
                val name = line.substring(0, idx).trim().lowercase()
                val value = line.substring(idx + 1).trim()
                if (name == "content-length") contentLength = value.toIntOrNull() ?: 0
            }
            if (contentLength < 0 || contentLength > maxBodyBytes) {
                writeResponse(output, 413, """{"error":"body too large"}""")
                return
            }
            val body = ByteArray(contentLength)
            var read = 0
            while (read < contentLength) {
                val n = input.read(body, read, contentLength - read)
                if (n < 0) break
                read += n
            }

            when {
                path == "/.well-known/agent-card.json" || path == "/.well-known/agent.json" -> {
                    if (method != "GET") {
                        writeResponse(output, 405, """{"error":"method not allowed"}""")
                        return
                    }
                    writeResponse(output, 200, publisher.cardJson().toString(), cacheControl = "no-store")
                }
                path == "/" -> {
                    if (method != "POST") {
                        writeResponse(output, 405, """{"error":"method not allowed"}""")
                        return
                    }
                    val raw = String(body, 0, read, Charsets.UTF_8)
                    val response = runBlocking(Dispatchers.IO) { handleRpc(raw) }
                    writeResponse(output, 200, response)
                }
                else -> writeResponse(output, 404, """{"error":"not found"}""")
            }
        }
    }

    /** 读一行（以 \r\n 或 \n 结尾），不含行尾；流结束返回 null。 */
    private fun readLine(input: InputStream): String? {
        val buffer = ByteArrayOutputStream()
        while (true) {
            val b = input.read()
            if (b < 0) return if (buffer.size() == 0) null else buffer.toString("UTF-8")
            if (b == '\n'.code) break
            if (b != '\r'.code) buffer.write(b)
            if (buffer.size() > 16 * 1024) return null
        }
        return buffer.toString("UTF-8")
    }

    private fun writeResponse(output: OutputStream, code: Int, body: String, cacheControl: String? = null) {
        val bytes = body.toByteArray(Charsets.UTF_8)
        val reason = when (code) {
            200 -> "OK"; 400 -> "Bad Request"; 404 -> "Not Found"; 405 -> "Method Not Allowed"
            413 -> "Payload Too Large"; else -> "Error"
        }
        val head = buildString {
            append("HTTP/1.1 ").append(code).append(' ').append(reason).append("\r\n")
            append("Content-Type: application/json; charset=utf-8\r\n")
            append("Content-Length: ").append(bytes.size).append("\r\n")
            append("Connection: close\r\n")
            if (cacheControl != null) append("Cache-Control: ").append(cacheControl).append("\r\n")
            append("\r\n")
        }
        output.write(head.toByteArray(Charsets.UTF_8))
        output.write(bytes)
        output.flush()
    }

    private suspend fun handleRpc(raw: String): String {
        val request = runCatching { clusterJson.parseToJsonElement(raw).jsonObject }
            .getOrNull() ?: return jsonRpcError(JsonNull, -32700, "parse error")
        val id = request["id"] ?: JsonNull
        val method = request["method"]?.jsonPrimitive?.content
            ?: return jsonRpcError(id, -32600, "invalid request")
        // A2A 1.x 的 JSON-RPC 方法是 message/send；tasks/send 是 0.x 旧名，继续兼容
        if (method != "message/send" && method != "tasks/send") {
            return jsonRpcError(id, -32601, "only message/send is supported")
        }
        val params = request["params"]?.jsonObject
            ?: return jsonRpcError(id, -32602, "missing params")
        val message = params["message"]?.jsonObject
            ?: return jsonRpcError(id, -32602, "missing params.message")
        val metadata = params["metadata"]?.jsonObject
            ?: message["metadata"]?.jsonObject
            ?: JsonObject(emptyMap())
        val skillId = metadata["skillId"]?.jsonPrimitive?.content
            ?: publisher.localCard.skills.singleOrNull()?.id
            ?: return jsonRpcError(
                id, -32602,
                "skillId required in params.metadata.skillId when card has multiple skills",
            )

        val parts = A2aTaskAdapter.toClusterParts(
            message["parts"]?.jsonArray ?: JsonArray(emptyList()),
        )
        val inputModes = parts.mapNotNull { part ->
            when (part) {
                is TaskPart.Text -> "text/plain"
                is TaskPart.Data -> "application/json"
                is TaskPart.FileInline -> part.mime
                is TaskPart.FileRef -> part.mime
            }
        }.distinct().ifEmpty { listOf("text/plain") }

        val contextId = params["contextId"]?.jsonPrimitive?.content
            ?: message["contextId"]?.jsonPrimitive?.content
            ?: Ids.short("ctx_")
        val timeout = metadata["timeoutMillis"]?.jsonPrimitive?.content?.toLongOrNull() ?: 30_000L
        val requirement = TaskRequirement(
            skillId = skillId,
            inputModes = inputModes,
            dataPolicy = publisher.localCard.cluster.dataPolicy,
            timeoutMillis = timeout,
        )
        val result = node.dispatch(
            requirement,
            ClusterTaskDraft(skillId = skillId, parts = parts, contextId = contextId),
        )
        return jsonRpcResult(id, A2aTaskAdapter.toA2aTask(contextId, result))
    }

    private fun jsonRpcResult(id: JsonElement, result: JsonObject): String = buildJsonObject {
        put("jsonrpc", "2.0")
        put("id", id)
        put("result", result)
    }.toString()

    private fun jsonRpcError(id: JsonElement, code: Int, message: String): String = buildJsonObject {
        put("jsonrpc", "2.0")
        put("id", id)
        putJsonObject("error") {
            put("code", code)
            put("message", message)
        }
    }.toString()
}
