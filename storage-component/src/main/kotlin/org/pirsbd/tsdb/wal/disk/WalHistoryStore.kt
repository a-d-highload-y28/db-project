package org.pirsbd.tsdb.wal.disk

import kotlinx.serialization.json.*
import org.pirsbd.tsdb.wal.*
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.*
import java.nio.file.StandardOpenOption.*

/** Durable manifest. Positions are deliberately absent: only the WAL can prove a durable tip. */
internal class WalHistoryStore(
    private val directory: Path,
    private val fault: (String) -> Unit = {},
) {
    private val path = directory.resolve("history.json")
    @Volatile private var current: HistorySnapshot? = read()
    fun load(): HistorySnapshot? = current

    /** Stable volume identity, not a boot ID or write authority. Created before campaigning. */
    fun storageId(): String {
        val identityPath = directory.resolve("node-id")
        if (Files.exists(identityPath)) return Files.readString(identityPath).also(::requireUuid)
        val id = java.util.UUID.randomUUID().toString()
        val temporary = directory.resolve("node-id.tmp")
        FileChannel.open(temporary, CREATE, TRUNCATE_EXISTING, WRITE).use {
            val bytes = ByteBuffer.wrap(id.toByteArray())
            while (bytes.hasRemaining()) it.write(bytes)
            it.force(true)
        }
        Files.move(temporary, identityPath, StandardCopyOption.ATOMIC_MOVE)
        FileChannel.open(directory, READ).use { it.force(true) }
        return id
    }

    fun install(clusterId: String, definition: TimelineDefinition, joined: Boolean) {
        val old = current
        require(old == null || old.clusterId == clusterId) { "Foreign cluster" }
        require(old?.quarantined != true) { "Quarantined WAL" }
        val existing = old?.timelines?.find { it.id == definition.id }
        require(existing == null || existing == definition) { "Immutable timeline definition" }
        require(definition.parentId == null || old?.timelines?.any { it.id == definition.parentId } == true) { "Missing parent" }
        require(old != null || definition.parentId == null) { "Missing root" }
        val updated = HistorySnapshot(clusterId, definition.id,
            (old?.timelines.orEmpty() + definition).distinct(), null, joined || old?.joined == true, false)
        validateHistory(updated)
        persist(updated, null)
    }

    fun quarantine(reason: String) {
        persist(checkNotNull(current) { "Cannot quarantine an unidentified WAL" }.copy(quarantined = true), reason)
    }

    private fun read(): HistorySnapshot? {
        if (!Files.exists(path)) return null
        val json = Json.parseToJsonElement(Files.readString(path)).jsonObject
        fun JsonObject.text(name: String) = getValue(name).jsonPrimitive.content
        return HistorySnapshot(json.text("clusterId"), json.text("activeTimelineId"),
            json.getValue("timelines").jsonArray.map { element ->
                val d = element.jsonObject
                TimelineDefinition(d.text("id"), d["parentId"]?.jsonPrimitive?.contentOrNull, d.getValue("forkAfterLsn").jsonPrimitive.long)
            }, null, json.getValue("joined").jsonPrimitive.boolean, json.getValue("quarantined").jsonPrimitive.boolean)
            .also(::validateHistory)
    }

    private fun persist(history: HistorySnapshot, reason: String?) {
        val json = buildJsonObject {
            put("clusterId", history.clusterId); put("activeTimelineId", history.activeTimelineId)
            put("joined", history.joined); put("quarantined", history.quarantined)
            reason?.let { put("reason", it) }
            putJsonArray("timelines") {
                history.timelines.forEach { d -> add(buildJsonObject {
                    put("id", d.id); put("parentId", d.parentId?.let(::JsonPrimitive) ?: JsonNull); put("forkAfterLsn", d.forkAfterLsn)
                }) }
            }
        }.toString().toByteArray()
        Files.createDirectories(directory)
        val temporary = directory.resolve("history.json.tmp")
        FileChannel.open(temporary, CREATE, TRUNCATE_EXISTING, WRITE).use {
            val bytes = ByteBuffer.wrap(json)
            while (bytes.hasRemaining()) it.write(bytes)
            fault("file-sync"); it.force(true)
        }
        fault("before-rename")
        Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        fault("after-rename")
        FileChannel.open(directory, READ).use { fault("directory-sync"); it.force(true) }
        current = history
    }
}
