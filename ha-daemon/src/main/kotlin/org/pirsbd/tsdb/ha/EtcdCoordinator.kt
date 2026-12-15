package org.pirsbd.tsdb.ha

import io.etcd.jetcd.*
import io.etcd.jetcd.op.*
import io.etcd.jetcd.options.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

class EtcdCoordinator(
    private val settings: HaSettings,
    private val clock: MonotonicClock = MonotonicClock.SYSTEM,
) : Coordinator {
    private val client = Client.builder().endpoints(*settings.endpoints.toTypedArray()).build()
    private val kv = client.kvClient
    private val leases = client.leaseClient
    private val json = jacksonObjectMapper()
    private val prefix = "/tsdb/${settings.clusterId}/"
    private var memberLease: Long? = null
    private val leaderKey get() = key("leader")
    private fun key(suffix: String) = ByteSequence.from(prefix + suffix, UTF_8)
    private fun bytes(value: Any) = ByteSequence.from(json.writeValueAsBytes(value))
    private fun <T> decode(value: KeyValue, type: Class<T>): T = json.readValue(value.value.bytes, type)
    private suspend fun <T> CompletableFuture<T>.bounded(): T = withContext(Dispatchers.IO) {
        get(settings.rpcTimeoutMillis, TimeUnit.MILLISECONDS)
    }

    override suspend fun readView(): ClusterView {
        // A single linearizable range read gives one consistent cluster/head/leader snapshot.
        val entries = kv.get(key(""), GetOption.builder().isPrefix(true).build()).bounded().kvs
            .associateBy { it.key.toString(UTF_8).removePrefix(prefix) }
        val initialization = entries["cluster"]?.let { decode(it, ClusterInitialization::class.java) }
        require(initialization == null || initialization.clusterId == settings.clusterId) { "Foreign cluster initialization record" }
        val initialized = initialization != null
        return ClusterView(settings.clusterId, initialized, entries["head"]?.value?.toString(UTF_8), entries["head"]?.modRevision,
            entries.filterKeys { it.startsWith("timelines/") }.values.map { decode(it, TimelineDefinition::class.java) },
            entries["leader"]?.let { decode(it, LeaderRecord::class.java) }, initialization?.bootstrapIntent)
    }

    override suspend fun tryAcquire(member: MemberStatus, definition: TimelineDefinition, expectedHeadRevision: Long?, bootstrap: Boolean): LeadershipClaim? {
        require(member.nodeId == settings.nodeId)
        if (member.mode == NodeMode.DIVERGED || member.history?.quarantined == true) return null
        if (bootstrap && (settings.nodeId != settings.bootstrapNodeId || definition.parentId != null || member.storageId == null)) return null
        if (!bootstrap && (member.history?.joined != true || definition.parentId == null || expectedHeadRevision == null)) return null
        requireUuid(definition.id)
        val start = clock.nowNanos()
        val recovery = bootstrap && expectedHeadRevision != null
        val existingCluster = kv.get(key("cluster")).bounded().kvs.singleOrNull()
        if (recovery) {
            val view = readView()
            if (!canRecoverBootstrap(member, view, settings) ||
                view.timelines.singleOrNull { it.id == view.head } != definition) return null
        } else if (bootstrap && existingCluster != null) return null
        if (!bootstrap) {
            if (existingCluster == null || decode(existingCluster, ClusterInitialization::class.java).clusterId != settings.clusterId) return null
        }
        val lease = leases.grant(settings.leaseTtlSeconds).bounded().id
        val record = LeaderRecord(settings.nodeId, settings.dbHttpAddress, settings.dbReplicationAddress, definition.id, LeaderPhase.PROMOTING)
        val predicates = mutableListOf(Cmp(leaderKey, Cmp.Op.EQUAL, CmpTarget.version(0)),
            Cmp(key("timelines/${definition.id}"), Cmp.Op.EQUAL,
                if (recovery) CmpTarget.value(bytes(definition)) else CmpTarget.version(0)))
        predicates += if (expectedHeadRevision == null) Cmp(key("head"), Cmp.Op.EQUAL, CmpTarget.version(0))
            else Cmp(key("head"), Cmp.Op.EQUAL, CmpTarget.modRevision(expectedHeadRevision))
        predicates += if (bootstrap && !recovery) Cmp(key("cluster"), Cmp.Op.EQUAL, CmpTarget.version(0))
            else Cmp(key("cluster"), Cmp.Op.EQUAL, CmpTarget.value(checkNotNull(existingCluster).value))
        val puts = mutableListOf(Op.put(leaderKey, bytes(record), PutOption.builder().withLeaseId(lease).build()))
        if (!recovery) {
            puts += Op.put(key("head"), ByteSequence.from(definition.id, UTF_8), PutOption.DEFAULT)
            puts += Op.put(key("timelines/${definition.id}"), bytes(definition), PutOption.DEFAULT)
        }
        if (bootstrap && !recovery) puts += Op.put(key("cluster"), bytes(ClusterInitialization(settings.clusterId,
            BootstrapIntent(checkNotNull(member.storageId), settings.nodeId, definition.id, false))), PutOption.DEFAULT)
        try {
            val result = kv.txn().If(*predicates.toTypedArray()).Then(*puts.toTypedArray()).commit().bounded()
            if (!result.isSucceeded) { leases.revoke(lease).bounded(); return null }
            return LeadershipClaim(LeadershipToken(settings.nodeId, definition.id, lease, result.header.revision),
                start, settings.leaseTtlSeconds * 1000)
        } catch (failure: Throwable) {
            // Ambiguous acquisition must not authorize writes. Revoking only this grant cannot affect a successor.
            runCatching { leases.revoke(lease).bounded() }
            throw failure
        }
    }

    private fun owns(value: KeyValue?, token: LeadershipToken): Boolean = value != null &&
        value.createRevision == token.leaderCreateRevision && value.lease == token.leaseId &&
        decode(value, LeaderRecord::class.java).let { it.nodeId == token.nodeId && it.timelineId == token.timelineId }

    private suspend fun owner(token: LeadershipToken): KeyValue? =
        kv.get(leaderKey).bounded().kvs.singleOrNull()?.takeIf { owns(it, token) }

    private fun predicates(value: KeyValue) = arrayOf(
        Cmp(leaderKey, Cmp.Op.EQUAL, CmpTarget.createRevision(value.createRevision)),
        Cmp(leaderKey, Cmp.Op.EQUAL, CmpTarget.value(value.value)),
    )

    override suspend fun confirm(token: LeadershipToken): LeadershipClaim? {
        val start = clock.nowNanos()
        owner(token) ?: return null
        val keepalive = leases.keepAliveOnce(token.leaseId).bounded()
        if (keepalive.ttl <= 0 || owner(token) == null) return null
        return LeadershipClaim(token, start, keepalive.ttl * 1000)
    }

    override suspend fun publishReady(token: LeadershipToken): Boolean {
        val value = owner(token) ?: return false
        val updated = decode(value, LeaderRecord::class.java).copy(phase = LeaderPhase.READY)
        val cluster = kv.get(key("cluster")).bounded().kvs.singleOrNull() ?: return false
        val initialization = decode(cluster, ClusterInitialization::class.java)
        val operations = mutableListOf(Op.put(leaderKey, bytes(updated), PutOption.builder().withLeaseId(token.leaseId).build()))
        if (!initialization.bootstrapIntent.completed) operations += Op.put(key("cluster"),
            bytes(initialization.copy(bootstrapIntent = initialization.bootstrapIntent.copy(completed = true))), PutOption.DEFAULT)
        return kv.txn().If(*predicates(value), Cmp(key("cluster"), Cmp.Op.EQUAL, CmpTarget.value(cluster.value)))
            .Then(*operations.toTypedArray()).commit().bounded().isSucceeded
    }

    override suspend fun release(token: LeadershipToken): Boolean {
        val value = owner(token) ?: return false
        val released = kv.txn().If(*predicates(value)).Then(Op.delete(leaderKey, DeleteOption.DEFAULT)).commit().bounded().isSucceeded
        if (released) runCatching { leases.revoke(token.leaseId).bounded() }
        return released
    }

    override suspend fun publishMember(member: MemberStatus) {
        val lease = memberLease?.let {
            runCatching { leases.keepAliveOnce(it).bounded().takeIf { response -> response.ttl > 0 }?.id }.getOrNull()
        } ?: leases.grant(settings.leaseTtlSeconds).bounded().id.also { memberLease = it }
        kv.put(key("members/${settings.nodeId}"), bytes(member), PutOption.builder().withLeaseId(lease).build()).bounded()
    }
    override fun close() { client.close() }
}
