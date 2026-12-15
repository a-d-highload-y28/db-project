package org.pirsbd.tsdb.ha

import java.util.UUID
import kotlin.test.*

internal fun settings(cluster: String = UUID.randomUUID().toString(), node: String = UUID.randomUUID().toString(),
    bootstrap: String = node, endpoints: List<String> = listOf("http://127.0.0.1:23790")) =
    HaSettings(cluster, node, bootstrap, "http://localhost:8080", "grpc://localhost:9090", "test-token", endpoints)

class EtcdCoordinatorTest {
    @Test fun `invalid namespace endpoints and unsafe timing cannot start daemon`() {
        val valid = settings()
        assertFailsWith<IllegalArgumentException> { valid.copy(clusterId = "../foreign") }
        assertFailsWith<IllegalArgumentException> { valid.copy(dbReplicationAddress = "localhost:9090") }
        assertFailsWith<IllegalArgumentException> { valid.copy(controlToken = "") }
        assertFailsWith<IllegalArgumentException> { valid.copy(leaseTtlSeconds = 10) }
        assertFailsWith<IllegalArgumentException> { valid.copy(grantMaxMillis = 10001) }
        assertFailsWith<IllegalArgumentException> { valid.copy(rpcTimeoutMillis = 0) }
        assertFailsWith<IllegalArgumentException> { valid.copy(endpoints = emptyList()) }
    }
}
