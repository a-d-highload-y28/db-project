package org.pirsbd.tsdb.ha

import kotlinx.coroutines.runBlocking

fun main() {
    val env = System.getenv()
    fun required(name: String) = requireNotNull(env[name]) { "Missing $name" }
    val settings = HaSettings(
        required("TSDB_CLUSTER_ID"), required("TSDB_NODE_ID"), required("TSDB_BOOTSTRAP_NODE_ID"),
        required("TSDB_DB_HTTP_ADDRESS"), required("TSDB_DB_REPLICATION_ADDRESS"),
        required("TSDB_HA_CONTROL_TOKEN"), required("ETCD_ENDPOINTS").split(","),
    )
    DbControlClient(settings).use { db ->
        val loop = HaLoop(EtcdCoordinator(settings), db, settings)
        Runtime.getRuntime().addShutdownHook(Thread { runBlocking { loop.close() } })
        runBlocking { loop.run() }
    }
}
