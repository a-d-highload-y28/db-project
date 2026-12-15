package org.pirsbd.tsdb.wal

import org.pirsbd.tsdb.wal.mem.WalEntry
import java.util.UUID

data class TimelineDefinition(val id: String, val parentId: String?, val forkAfterLsn: Long)
data class WalIdentity(val clusterId: String, val timelineId: String)
data class WalPosition(val timelineId: String, val lsn: Long)
data class ReplicatedWalRecord(val identity: WalIdentity, val lsn: Long, val entry: WalEntry)
data class HistorySnapshot(
    val clusterId: String,
    val activeTimelineId: String,
    val timelines: List<TimelineDefinition>,
    val durablePosition: WalPosition?,
    val joined: Boolean,
    val quarantined: Boolean,
)
enum class HistoryRelation { BEHIND, MATCHED, AHEAD, DIVERGED, FOREIGN_CLUSTER, UNKNOWN }

fun requireUuid(value: String) {
    require(runCatching { UUID.fromString(value).toString() == value }.getOrDefault(false)) { "Invalid UUID: $value" }
}

/** Missing parents are allowed for diagnostics, but never establish compatibility. */
fun validateHistory(history: HistorySnapshot) {
    requireUuid(history.clusterId)
    requireUuid(history.activeTimelineId)
    val definitions = history.timelines.associateBy { it.id }
    require(definitions.size == history.timelines.size) { "Duplicate timeline ID" }
    history.timelines.forEach { definition ->
        requireUuid(definition.id)
        definition.parentId?.let(::requireUuid)
        require(if (definition.parentId == null) definition.forkAfterLsn == -1L else definition.forkAfterLsn >= -1L)
        val seen = hashSetOf<String>()
        var current: TimelineDefinition? = definition
        while (current != null) {
            require(seen.add(current.id)) { "Cyclic timeline ancestry" }
            val parent = definitions[current.parentId]
            if (parent != null) require(current.forkAfterLsn >= parent.forkAfterLsn) { "Fork precedes inherited history" }
            current = parent
        }
    }
    history.durablePosition?.let {
        requireUuid(it.timelineId); require(it.lsn >= 0)
        if (complete(history)) require(it.timelineId == resolveTimeline(history, it.lsn)) { "Durable tip is not on active ancestry" }
    }
}

private fun complete(history: HistorySnapshot): Boolean {
    val definitions = history.timelines.associateBy { it.id }
    var current = definitions[history.activeTimelineId] ?: return false
    while (current.parentId != null) current = definitions[current.parentId] ?: return false
    return true
}

/** Resolves the owner of a logical LSN, including inherited records at a fork boundary. */
fun timelineAt(history: HistorySnapshot, lsn: Long): String {
    require(lsn >= -1)
    validateHistory(history)
    return resolveTimeline(history, lsn)
}

private fun resolveTimeline(history: HistorySnapshot, lsn: Long): String {
    val definitions = history.timelines.associateBy { it.id }
    var current = requireNotNull(definitions[history.activeTimelineId]) { "Missing active timeline" }
    while (current.parentId != null && lsn <= current.forkAfterLsn) {
        current = requireNotNull(definitions[current.parentId]) { "Missing parent" }
    }
    return current.id
}

fun promotionParent(history: HistorySnapshot): String {
    validateHistory(history)
    val active = requireNotNull(history.timelines.find { it.id == history.activeTimelineId })
    val last = history.durablePosition?.lsn ?: -1
    return if (last >= active.forkAfterLsn) active.id else timelineAt(history, last)
}

fun classifyHistory(local: HistorySnapshot, authoritative: HistorySnapshot): HistoryRelation {
    validateHistory(local)
    validateHistory(authoritative)
    if (local.clusterId != authoritative.clusterId) return HistoryRelation.FOREIGN_CLUSTER
    val definitions = (local.timelines + authoritative.timelines).groupBy { it.id }
    require(definitions.values.all { group -> group.distinct().size == 1 }) { "Timeline definitions are immutable" }
    if (!complete(local) || !complete(authoritative)) return HistoryRelation.UNKNOWN
    val left = local.durablePosition?.lsn ?: -1
    val right = authoritative.durablePosition?.lsn ?: -1
    // Both paths must agree at the common tip. A fork cannot reconverge.
    val common = minOf(left, right)
    if (common >= 0 && timelineAt(local, common) != timelineAt(authoritative, common)) return HistoryRelation.DIVERGED
    return when {
        left < right -> HistoryRelation.BEHIND
        left > right -> {
            // Same-timeline ahead is diagnostic, but an ancestor beyond the accepted fork is abandoned.
            if (timelineAt(local, left) != timelineAt(authoritative, left)) HistoryRelation.DIVERGED
            else HistoryRelation.AHEAD
        }
        else -> HistoryRelation.MATCHED
    }
}
