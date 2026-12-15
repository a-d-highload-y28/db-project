package coordination

import org.pirsbd.tsdb.wal.TimelineDefinition
import replication.coordination.*
import java.util.UUID
import kotlin.test.*

class ManagedNodeStateTest {
    private var now = 0L
    private val clock = MonotonicClock { now }
    private val cluster = UUID.randomUUID().toString()
    private fun promote(state: ManagedNodeState, sequence: Long = 2): PromoteRequest {
        val generation = state.freeze(FreezeRequest(state.status().bootId, sequence - 1))
        val timeline = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
        return PromoteRequest(state.status().bootId, sequence, generation, cluster, timeline,
            LeadershipToken(UUID.randomUUID().toString(), timeline.id, 12, 42), 10000)
    }

    @Test fun `grant expires locally and renew cannot revive expired tenure`() {
        val state = ManagedNodeState(clock)
        val request = promote(state)
        state.activate(request)
        state.check(request.frozenGeneration)
        now = 9_999_000_000
        state.check(request.frozenGeneration)
        now = 10_000_000_000
        assertFailsWith<AuthorityRejected> { state.check(request.frozenGeneration) }
        assertEquals(NodeMode.FENCED, state.status().mode)
        assertFailsWith<ControlConflict> { state.renew(RenewRequest(request.bootId, 3, request.token, 10000)) }
    }

    @Test fun `stale boot generation token sequence and oversized grants never authorize writes`() {
        val state = ManagedNodeState(clock)
        val request = promote(state)
        assertFailsWith<ControlConflict> { state.activate(request.copy(bootId = UUID.randomUUID().toString())) }
        assertFailsWith<ControlConflict> { state.activate(request.copy(grantMillis = 10001)) }
        assertFailsWith<ControlConflict> { state.activate(request.copy(frozenGeneration = request.frozenGeneration - 1)) }
        state.activate(request)
        state.activate(request) // exact retry does not extend deadline
        now = 5_000_000_000
        state.activate(request)
        assertEquals(5000, state.status().remainingGrantMillis)
        assertFailsWith<ControlConflict> { state.renew(RenewRequest(request.bootId, 2, request.token, 5000)) }
        assertFailsWith<ControlConflict> { state.renew(RenewRequest(request.bootId, 3, request.token.copy(leaseId = 99), 5000)) }
    }

    @Test fun `old fence cannot disable a later tenure and fenced renew remains rejected`() {
        val state = ManagedNodeState(clock)
        val first = promote(state)
        state.activate(first)
        state.fence(FenceRequest(first.bootId, 3, first.frozenGeneration, first.token, "lost lease"))
        assertFailsWith<ControlConflict> { state.renew(RenewRequest(first.bootId, 4, first.token, 10000)) }
        val next = promote(state, 5)
        state.activate(next)
        assertFailsWith<ControlConflict> { state.fence(FenceRequest(first.bootId, 6, first.frozenGeneration, first.token, "stale")) }
        state.check(next.frozenGeneration)
        assertEquals(NodeMode.FENCED, ManagedNodeState(clock).status().mode)
        assertNotEquals(first.bootId, ManagedNodeState(clock).status().bootId)
    }
}
