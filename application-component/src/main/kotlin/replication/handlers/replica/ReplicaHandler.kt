package replication.handlers.replica

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

interface ReplicaHandler {
    suspend fun apply(entry: WalEntryDto)
}
