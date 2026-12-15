package org.pirsbd.tsdb.ha

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.pirsbd.tsdb.wal.HistorySnapshot
import replication.coordination.*
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.net.URI
import java.net.http.*
import java.time.Duration

interface DbControls {
    suspend fun status(): ManagedNodeStatus
    suspend fun freeze(request: FreezeRequest): FrozenNode
    suspend fun promote(request: PromoteRequest): ManagedNodeStatus
    suspend fun renew(request: RenewRequest): ManagedNodeStatus
    suspend fun follow(request: FollowRequest): ManagedNodeStatus
    suspend fun fence(request: FenceRequest): ManagedNodeStatus
    suspend fun diverge(request: DivergeRequest): ManagedNodeStatus
    suspend fun remoteHistory(address: String): HistorySnapshot
}

class DbControlClient(private val settings: HaSettings) : DbControls, AutoCloseable {
    private val timeout = Duration.ofMillis(settings.rpcTimeoutMillis)
    private val http = HttpClient.newBuilder().connectTimeout(timeout).build()
    private val json = jacksonObjectMapper()
    private suspend fun <T> call(path: String, payload: Any?, type: Class<T>, base: String = settings.dbHttpAddress, internal: Boolean = true): T =
        withContext(Dispatchers.IO) {
            val request = HttpRequest.newBuilder(URI(base.trimEnd('/') + path)).timeout(timeout).header("Content-Type", "application/json")
            if (internal) request.header("X-TSDB-HA-Token", settings.controlToken)
            if (payload == null) request.GET() else request.POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(payload)))
            val response = http.send(request.build(), HttpResponse.BodyHandlers.ofByteArray())
            check(response.statusCode() == 200) { "DB control $path returned ${response.statusCode()}; refresh status before next command" }
            json.readValue(response.body(), type)
        }
    override suspend fun status() = call("/internal/ha/status", null, ManagedNodeStatus::class.java)
    override suspend fun freeze(request: FreezeRequest) = call("/internal/ha/freeze", request, FrozenNode::class.java)
    override suspend fun promote(request: PromoteRequest) = call("/internal/ha/promote", request, ManagedNodeStatus::class.java)
    override suspend fun renew(request: RenewRequest) = call("/internal/ha/renew", request, ManagedNodeStatus::class.java)
    override suspend fun follow(request: FollowRequest) = call("/internal/ha/follow", request, ManagedNodeStatus::class.java)
    override suspend fun fence(request: FenceRequest) = call("/internal/ha/fence", request, ManagedNodeStatus::class.java)
    override suspend fun diverge(request: DivergeRequest) = call("/internal/ha/diverge", request, ManagedNodeStatus::class.java)
    override suspend fun remoteHistory(address: String): HistorySnapshot {
        validateEndpoint(address, "http")
        val status = call("/replication/status", null, ManagedNodeStatus::class.java, address, false)
        check(status.mode == NodeMode.PRIMARY) { "Remote DB is not primary" }
        return checkNotNull(status.history)
    }
    override fun close() { http.close() }
}
