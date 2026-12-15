package follower.client

import config.ReplicationConfig
import follower.FollowerReplicationState
import follower.ReplicaApplyException
import io.grpc.Status
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.SessionAccepted
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.Wal
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import replication.coordination.ReplicaState
import replication.coordination.ReplicaStopReason
import kotlin.test.Test
import kotlin.test.assertEquals

@OptIn(ExperimentalCoroutinesApi::class)
class InitialAttachmentTest {
    private val state = FollowerReplicationState()
    private val settings = ReplicationConfig.StartupRetry()

    @Test
    fun `five transient failures exhaust startup with capped backoff and no final delay`() = runTest {
        val attempts = mutableListOf<Long>()
        ReplicationSessionRunner(settings, state, {}) { closed ->
            attempts += currentTime
            closed(Status.UNAVAILABLE)
            emptyFlow()
        }.run()

        assertEquals(listOf(0L, 3_000L, 9_000L, 21_000L, 36_000L), attempts)
        assertEquals(36_000L, currentTime)
        assertEquals(ReplicaStopReason.STARTUP_EXHAUSTED, state.status().reason)
    }

    @Test
    fun `acceptance on attempt two survives the startup timer and later closure never retries`() = runTest {
        var attempts = 0
        lateinit var close: (Status) -> Unit
        val runner = ReplicationSessionRunner(settings, state, {}) { closed ->
            attempts++
            if (attempts == 1) {
                emptyFlow()
            } else {
                close = closed
                flow {
                    emit(SessionAccepted)
                    awaitCancellation()
                }
            }
        }
        val job = launch { runner.run() }
        advanceTimeBy(20_000)
        assertEquals(ReplicaState.FOLLOWING, state.status().state)
        assertEquals(2, attempts)
        close(Status.UNAVAILABLE)
        advanceUntilIdle()
        job.join()
        assertEquals(ReplicaStopReason.TRANSPORT_LOST, state.status().reason)
        assertEquals(2, attempts)
    }

    @Test
    fun `startup timer cancels a call that never confirms acceptance`() = runTest {
        val cancellations = mutableListOf<Long>()
        val runner = ReplicationSessionRunner(settings.copy(maxAttempts = 2), state, {}) {
            flow {
                try {
                    awaitCancellation()
                } finally {
                    cancellations += currentTime
                }
            }
        }
        runner.run()
        assertEquals(listOf(10_000L, 23_000L), cancellations)
        assertEquals(ReplicaStopReason.STARTUP_EXHAUSTED, state.status().reason)
    }

    @Test
    fun `admission rejection is terminal immediately`() = runTest {
        var attempts = 0
        ReplicationSessionRunner(settings, state, {}) { closed ->
            attempts++
            closed(Status.ALREADY_EXISTS)
            emptyFlow()
        }.run()
        assertEquals(1, attempts)
        assertEquals(0L, currentTime)
        assertEquals(ReplicaStopReason.SESSION_REJECTED, state.status().reason)
    }

    @Test
    fun `cancellation during startup backoff schedules no more attempts`() = runTest {
        var attempts = 0
        val runner = ReplicationSessionRunner(settings, state, {}) {
            attempts++
            emptyFlow()
        }
        val job = launch { runner.run() }
        runCurrent()
        job.cancelAndJoin()
        advanceUntilIdle()
        assertEquals(1, attempts)
    }

    @Test
    fun `a local apply failure wins over the cancellation status and never retries`() = runTest {
        var attempts = 0
        val runner = ReplicationSessionRunner(settings, state, {
            throw ReplicaApplyException(0L, IllegalStateException("apply failed"))
        }) { closed ->
            attempts++
            flow {
                try {
                    emit(SessionAccepted)
                    emit(Wal(0L, WalEntryDto.Flush(1L)))
                    awaitCancellation()
                } finally {
                    closed(Status.CANCELLED)
                }
            }
        }
        runner.run()
        assertEquals(1, attempts)
        assertEquals(ReplicaStopReason.APPLY_FAILED, state.status().reason)
        assertEquals(-1L, state.status().appliedLsn)
    }

    @Test
    fun `transport close cannot overtake the queued acceptance frame`() = runTest {
        var attempts = 0
        ReplicationSessionRunner(settings, state, {}) { closed ->
            attempts++
            val queued = flowOf(SessionAccepted)
            closed(Status.OK)
            queued
        }.run()
        assertEquals(1, attempts)
        assertEquals(ReplicaStopReason.TRANSPORT_LOST, state.status().reason)
    }

    @Test
    fun `transport close cannot hide a malformed first frame`() = runTest {
        var attempts = 0
        ReplicationSessionRunner(settings, state, {}) { closed ->
            attempts++
            val queued = flowOf(LsnNotification(0L))
            closed(Status.UNAVAILABLE)
            queued
        }.run()
        assertEquals(1, attempts)
        assertEquals(ReplicaStopReason.PROTOCOL_ERROR, state.status().reason)
    }
}
