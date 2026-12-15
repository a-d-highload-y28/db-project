package org.pirsbd.tsdb.ha

import coordination.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.pirsbd.tsdb.wal.*
import replication.coordination.*

class HaControlService(
    private val wal: ManagedWal,
    private val state: ManagedNodeState,
    private val lifecycle: ManagedReplicationLifecycle,
) {
    private val commands = Mutex()
    private val accepted = mutableMapOf<Long, Pair<Any, Any>>()
    fun status() = state.status()
    suspend fun freeze(request: FreezeRequest): FrozenNode =
        command(request.bootId, request.sequence, request) { lifecycle.stopAndDrain(request) }
    suspend fun promote(request: PromoteRequest): ManagedNodeStatus =
        command(request.bootId, request.sequence, request) {
            val before = state.status()
            if (before.generation != request.frozenGeneration || before.mode != NodeMode.FENCED ||
                request.grantMillis !in 1..10000 || request.token.timelineId != request.timeline.id) {
                throw ControlConflict("Invalid promotion or frozen generation")
            }
            try {
                wal.installTimeline(request.clusterId, request.timeline, true)
                state.activate(request)
                lifecycle.servePrimary(request.token)
                state.status()
            } catch (failure: Throwable) {
                state.forceFence("promotion failed")
                throw failure
            }
        }
    suspend fun renew(request: RenewRequest): ManagedNodeStatus = command(request.bootId, request.sequence, request) {
        state.renew(request); state.status()
    }
    suspend fun follow(request: FollowRequest): ManagedNodeStatus = command(request.bootId, request.sequence, request) {
        lifecycle.follow(request); state.status()
    }
    suspend fun fence(request: FenceRequest): ManagedNodeStatus = command(request.bootId, request.sequence, request) {
        state.fence(request); lifecycle.disconnect(); state.status()
    }
    suspend fun diverge(request: DivergeRequest): ManagedNodeStatus = command(request.bootId, request.sequence, request) {
        state.markDiverged(request); lifecycle.disconnect(); wal.quarantine(request.reason); state.status()
    }

    @Suppress("UNCHECKED_CAST")
    private suspend fun <T : Any> command(boot: String, sequence: Long, payload: Any, action: suspend () -> T): T = commands.withLock {
        val status = state.status()
        if (boot != status.bootId) throw ControlConflict("Wrong boot")
        accepted[sequence]?.let {
            if (it.first != payload) throw ControlConflict("Conflicting command retry")
            return@withLock it.second as T
        }
        if (sequence <= status.controlSequence) throw ControlConflict("Stale command")
        try { action().also { accepted[sequence] = payload to it } }
        catch (failure: IllegalArgumentException) { throw ControlConflict(failure.message ?: "Invalid control") }
    }
}
