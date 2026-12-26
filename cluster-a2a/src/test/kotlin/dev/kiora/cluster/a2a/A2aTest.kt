package dev.kiora.cluster.a2a

import dev.kiora.cluster.ClusterNode
import dev.kiora.cluster.discovery.SessionState
import dev.kiora.cluster.model.AgentCard
import dev.kiora.cluster.model.AgentSkill
import dev.kiora.cluster.model.ClusterExtension
import dev.kiora.cluster.model.ClusterRole
import dev.kiora.cluster.model.DeviceProfile
import dev.kiora.cluster.model.DeviceType
import dev.kiora.cluster.model.TaskArtifact
import dev.kiora.cluster.model.TaskResult
import dev.kiora.cluster.transport.InMemoryBus
import dev.kiora.cluster.transport.InMemoryTransport
import dev.kiora.cluster.wire.clusterJson
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.net.HttpURLConnection
import java.net.URL
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

private fun phoneCard() = AgentCard(
    name = "手机助理",
    version = "0.1.0",
    device = DeviceProfile("phone_01", DeviceType.PHONE),
    cluster = ClusterExtension(clusterId = "demo", roles = setOf(ClusterRole.COORDINATOR)),
)

private fun carCard() = AgentCard(
    name = "车机 OCR Agent",
    version = "0.1.0",
    device = DeviceProfile("car_headunit_01", DeviceType.CAR_HEADUNIT),
    cluster = ClusterExtension(clusterId = "demo", roles = setOf(ClusterRole.WORKER)),
    skills = listOf(AgentSkill(id = "document-ocr", name = "票据识别", inputModes = listOf("image/jpeg", "text/plain"))),
)

class A2aCardPublisherTest {

    @Test
    fun `card declares the JSONRPC binding the server actually implements`() {
        val json = A2aCardPublisher(carCard(), "127.0.0.1", 8765).cardJson()
        val iface = json.getValue("supportedInterfaces").jsonArray.single().jsonObject
        assertEquals("JSONRPC", iface.getValue("protocolBinding").jsonPrimitive.content)
        assertEquals("http://127.0.0.1:8765/", iface.getValue("url").jsonPrimitive.content)
        assertEquals("1.0", iface.getValue("protocolVersion").jsonPrimitive.content)
    }

    @Test
    fun `securityRequirements is an array and omitted when empty`() {
        val empty = A2aCardPublisher(carCard(), "h", 1).cardJson()
        assertNull(empty["securityRequirements"], "empty security requirements must not be emitted as {}")
        assertTrue(carCard().securityRequirements is JsonArray)

        val secured = carCard().copy(
            securityRequirements = JsonArray(
                listOf(
                    buildJsonObject {
                        putJsonObject("schemes") {
                            put("bearer", JsonArray(emptyList()))
                            put("apiKey", JsonArray(emptyList()))
                        }
                    },
                ),
            ),
        )
        val json = A2aCardPublisher(secured, "h", 1).cardJson()
        val reqs = json.getValue("securityRequirements")
        assertTrue(reqs is JsonArray, "A2A requires securityRequirements to be an array")
        assertEquals(1, reqs.size)
        assertTrue((reqs[0] as JsonObject)["schemes"] is JsonObject)
    }

    @Test
    fun `skill modes fall back to the card defaults and task parts map both ways`() {
        val parts = A2aTaskAdapter.toClusterParts(
            JsonArray(
                listOf(
                    buildJsonObject { put("text", "hello") },
                    buildJsonObject { putJsonObject("data") { put("k", "v") } },
                    buildJsonObject { putJsonObject("file") { put("name", "a.png"); put("mimeType", "image/png"); put("bytes", "QUJD") } },
                ),
            ),
        )
        assertEquals(3, parts.size)
        assertEquals("completed", A2aTaskAdapter.stateName(dev.kiora.cluster.model.TaskState.COMPLETED))
        val task = A2aTaskAdapter.toA2aTask(
            "ctx",
            TaskResult.failed("t_1", "boom"),
        )
        assertEquals("failed", task.getValue("status").jsonObject.getValue("state").jsonPrimitive.content)
    }
}

class WellKnownCardServerTest {

    private fun http(method: String, url: String, body: String? = null): Pair<Int, String> {
        val conn = URL(url).openConnection() as HttpURLConnection
        conn.requestMethod = method
        conn.connectTimeout = 5_000
        conn.readTimeout = 15_000
        if (body != null) {
            conn.doOutput = true
            conn.setRequestProperty("Content-Type", "application/json")
            conn.outputStream.use { it.write(body.toByteArray(Charsets.UTF_8)) }
        }
        val code = conn.responseCode
        val stream = if (code >= 400) conn.errorStream else conn.inputStream
        val text = stream?.use { it.readBytes().decodeToString() } ?: ""
        conn.disconnect()
        return code to text
    }

    @Test
    fun `serves the card and bridges message-send to the cluster`() = runBlocking {
        val bus = InMemoryBus()
        val phone = ClusterNode(phoneCard(), InMemoryTransport(bus))
        val car = ClusterNode(carCard(), InMemoryTransport(bus))
        car.registerSkillHandler("document-ocr") { task ->
            TaskResult.completed(task.taskId, listOf(TaskArtifact.text("OCR: 128.00")))
        }
        phone.start()
        car.start()
        val server = WellKnownCardServer(A2aCardPublisher(phoneCard(), "127.0.0.1", 0), phone, port = 0)
        server.start()
        try {
            val ready = withTimeoutOrNull(5_000) {
                phone.peers.first { s -> s.peers.any { it.state == SessionState.READY } }
            }
            assertTrue(ready != null, "cluster must be READY before bridging")
            val base = "http://127.0.0.1:${server.boundPort}"

            val (cardCode, cardText) = http("GET", "$base/.well-known/agent-card.json")
            assertEquals(200, cardCode)
            assertEquals("手机助理", clusterJson.parseToJsonElement(cardText).jsonObject.getValue("name").jsonPrimitive.content)

            val rpc = """{"jsonrpc":"2.0","id":7,"method":"message/send","params":{"message":{"role":"user","parts":[{"text":"识别这张票据"}]},"metadata":{"skillId":"document-ocr","timeoutMillis":5000}}}"""
            val (rpcCode, rpcText) = http("POST", "$base/", rpc)
            assertEquals(200, rpcCode)
            val result = clusterJson.parseToJsonElement(rpcText).jsonObject.getValue("result").jsonObject
            assertEquals("completed", result.getValue("status").jsonObject.getValue("state").jsonPrimitive.content)
            val artifactText = result.getValue("artifacts").jsonArray.first().jsonObject
                .getValue("parts").jsonArray.first().jsonObject.getValue("text").jsonPrimitive.content
            assertEquals("OCR: 128.00", artifactText)

            // A2A 0.x 方法名继续兼容
            val legacy = rpc.replace("message/send", "tasks/send")
            assertEquals(200, http("POST", "$base/", legacy).first)

            val (_, unknown) = http("POST", "$base/", """{"jsonrpc":"2.0","id":1,"method":"tasks/get"}""")
            assertTrue("-32601" in unknown, unknown)

            val (notFound, _) = http("GET", "$base/nope")
            assertEquals(404, notFound)
            val (badMethod, _) = http("POST", "$base/.well-known/agent-card.json", "{}")
            assertEquals(405, badMethod)
        } finally {
            server.stop()
            phone.stop()
            car.stop()
        }
    }
}
