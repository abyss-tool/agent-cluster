package dev.kiora.cluster.wire

import kotlinx.serialization.json.Json
import java.util.UUID

val clusterJson = Json {
    ignoreUnknownKeys = true
    encodeDefaults = true
    classDiscriminator = "kind"
    prettyPrint = false
    isLenient = false
}

object Ids {
    fun new(): String = UUID.randomUUID().toString()
    fun short(prefix: String = ""): String = prefix + UUID.randomUUID().toString().substring(0, 8)
}

fun nowMillis(): Long = System.currentTimeMillis()
