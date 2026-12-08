package org.pirsbd.tsdb

import follower.FollowerReplicationState
import follower.StreamingReplicationClientHandler
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto.Ack
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto.EntryRequest
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.SessionAccepted
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.Wal
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.MemoryWal
import primary.PrimaryClientBus
import primary.PrimaryReplicationHandler
import primary.PrimaryReplicationService
import replication.handlers.primary.DefaultPrimaryHandler
import replication.handlers.replica.DefaultReplicaHandler
import replication.handlers.replica.ReplicaHandler
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class InProcessReplicationTest {
    @TempDir
    private lateinit var directory: Path

    @Test
    fun `primary lookup serves an existing WAL entry without an announcement`() = runBlocking {
        MemoryWal().use { wal ->
            val handler = PrimaryReplicationHandler(DefaultPrimaryHandler(wal))
            val lsn = wal.submit(FlushEntry(20L)) { _, _ -> }.await()

            assertEquals(Wal(lsn, WalEntryDto.Flush(20L)), handler.handle(EntryRequest(lsn)))
        }
    }

    @Test
    fun `receipt ACK releases the primary before the follower applies its first entry`() = runBlocking {
        withTimeout(5_000) {
            val requests = Channel<ReplicationRequestDto>(Channel.UNLIMITED)
            val bus = PrimaryClientBus()
            val wal = MemoryWal(afterApply = bus::afterApply)
            DefaultTSDB(directory.resolve("primary"), wal = wal).use { primary ->
                val service = PrimaryReplicationService(bus, PrimaryReplicationHandler(DefaultPrimaryHandler(wal)))
                DefaultTSDB(directory.resolve("follower")).use { follower ->
                    val allowedToApply = CompletableDeferred<Unit>()
                    val caughtUp = CompletableDeferred<Unit>()
                    val followerState = FollowerReplicationState()
                    val replica = DefaultReplicaHandler(follower)
                    val followerHandler = StreamingReplicationClientHandler(followerState, requests::send, ReplicaHandler {
                        assertEquals(-1L, followerState.appliedLsn)
                        allowedToApply.await()
                        replica.apply(it)
                    })
                    val followerMessages = launch {
                        service.stream(requests.receiveAsFlow().map { it.toProto() }).collect { response ->
                            val dto = response.toDto()
                            if (dto != SessionAccepted) followerHandler.handle(dto)
                            if (followerState.appliedLsn == 0L) caughtUp.complete(Unit)
                        }
                    }
                    try {
                        while (!bus.hasFollower) yield()
                        primary.appender().use {
                            it.add(Labels.of(Label("__name__", "cpu")), 10L, 1.5)
                            it.commit()
                        }
                        assertEquals(-1L, followerState.appliedLsn)
                        assertFalse(hasSamples(follower))
                        allowedToApply.complete(Unit)
                        caughtUp.await()
                        assertTrue(hasSamples(follower))
                    } finally {
                        followerMessages.cancel()
                    }
                }
            }
        }
    }

    @Test
    fun `announcements do not duplicate outstanding pulls and only newer ones are acked`() = runBlocking {
        val requests = mutableListOf<ReplicationRequestDto>()
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, { requests.add(it) }, ReplicaHandler {})

        handler.handle(LsnNotification(-2L))
        handler.handle(LsnNotification(-1L))
        assertEquals(-1L, state.maxLsn)
        assertTrue(requests.isEmpty())

        handler.handle(LsnNotification(0L))
        handler.handle(LsnNotification(1L))
        handler.handle(LsnNotification(0L))
        handler.handle(LsnNotification(1L))
        assertEquals(1L, state.maxLsn)
        val expected = listOf(Ack(0L), EntryRequest(0L), Ack(1L), EntryRequest(1L))
        assertEquals(expected, requests)

        handler.handle(Wal(0L, WalEntryDto.Flush(1L)))
        handler.handle(Wal(1L, WalEntryDto.Flush(2L)))
        assertEquals(expected, requests)
        assertEquals(1L, state.appliedLsn)
    }

    @Test
    fun `follower uses the response LSN for applied progress`() = runBlocking {
        val requests = mutableListOf<ReplicationRequestDto>()
        val applied = mutableListOf<WalEntryDto>()
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, { requests.add(it) }, ReplicaHandler { applied.add(it) })
        val entry = WalEntryDto.Flush(20L)

        handler.handle(LsnNotification(2L))
        handler.handle(Wal(0L, entry))

        assertEquals(entry, applied.single())
        assertEquals(0L, state.appliedLsn)
        assertEquals(listOf(Ack(2L), EntryRequest(0L), EntryRequest(1L), EntryRequest(2L)), requests)
    }

    @Test
    fun `follower requests at most sixteen unapplied entries and refills on apply`() = runBlocking {
        val requests = mutableListOf<ReplicationRequestDto>()
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, { requests.add(it) }, ReplicaHandler {})

        handler.handle(LsnNotification(19L))
        assertEquals(listOf(Ack(19L)) + (0L..15L).map(::EntryRequest), requests)
        assertEquals(15L, state.highestRequestedLsn)

        handler.handle(LsnNotification(31L))
        assertEquals(Ack(31L), requests.last())
        assertEquals((0L..15L).map(::EntryRequest), requests.filterIsInstance<EntryRequest>())

        handler.handle(Wal(0L, WalEntryDto.Flush(1L)))
        assertEquals((0L..16L).map(::EntryRequest), requests.filterIsInstance<EntryRequest>())
        assertEquals(0L, state.appliedLsn)
        assertEquals(16L, state.highestRequestedLsn)

        for (lsn in 1L..31L) handler.handle(Wal(lsn, WalEntryDto.Flush(lsn + 1)))
        assertEquals((0L..31L).map(::EntryRequest), requests.filterIsInstance<EntryRequest>())
        assertEquals(31L, state.appliedLsn)
    }

    @Test
    fun `failed send leaves the highest requested LSN at the last successful send`() = runBlocking {
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, { request ->
            if (request == EntryRequest(1L)) error("send failed")
        }, ReplicaHandler {})

        assertFailsWith<IllegalStateException> { handler.handle(LsnNotification(2L)) }
        assertEquals(0L, state.highestRequestedLsn)
    }

    @Test
    fun `applied LSN only advances to a newer value`() {
        val state = FollowerReplicationState()

        assertTrue(state.advanceAppliedLsn(2L))
        assertFalse(state.advanceAppliedLsn(1L))
        assertEquals(2L, state.appliedLsn)
        assertFalse(state.advanceAppliedLsn(2L))
        assertTrue(state.advanceAppliedLsn(3L))
        assertEquals(3L, state.appliedLsn)
        assertEquals(-1L, state.maxLsn)
    }

    @Test
    fun `failed apply leaves the applied LSN unchanged`() = runBlocking {
        val requests = mutableListOf<ReplicationRequestDto>()
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, { requests.add(it) }, ReplicaHandler {
            if (it == WalEntryDto.Flush(2L)) error("apply failed")
        })

        handler.handle(LsnNotification(1L))
        handler.handle(Wal(0L, WalEntryDto.Flush(1L)))
        assertFailsWith<IllegalStateException> { handler.handle(Wal(1L, WalEntryDto.Flush(2L))) }
        assertEquals(0L, state.appliedLsn)
        assertEquals(listOf(Ack(1L), EntryRequest(0L), EntryRequest(1L)), requests)
    }

    @Test
    fun `WAL gaps, unrequested entries and unspecified payloads never reach storage`() = runBlocking {
        val applied = mutableListOf<WalEntryDto>()
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, {}, ReplicaHandler { applied.add(it) })
        val entry = WalEntryDto.Flush(1L)

        assertFailsWith<IllegalStateException> { handler.handle(Wal(0L, entry)) }
        handler.handle(LsnNotification(1L))
        assertFailsWith<IllegalStateException> { handler.handle(Wal(1L, entry)) }
        assertFailsWith<IllegalStateException> { handler.handle(Wal(0L, WalEntryDto.Unspecified)) }
        assertEquals(-1L, state.appliedLsn)
        assertTrue(applied.isEmpty())
    }

    @Test
    fun `duplicate WAL response never reaches storage a second time`() = runBlocking {
        val applied = mutableListOf<WalEntryDto>()
        val state = FollowerReplicationState()
        val handler = StreamingReplicationClientHandler(state, {}, ReplicaHandler { applied.add(it) })
        val entry = WalEntryDto.Flush(1L)

        handler.handle(LsnNotification(0L))
        handler.handle(Wal(0L, entry))
        assertFailsWith<IllegalStateException> { handler.handle(Wal(0L, entry)) }
        assertEquals(listOf<WalEntryDto>(entry), applied)
        assertEquals(0L, state.appliedLsn)
    }

    private fun hasSamples(db: DefaultTSDB): Boolean = db.querier(TimeRange(0L, 20L)).use {
        it.select(emptyList()).use { samples -> samples.next() }
    }
}
