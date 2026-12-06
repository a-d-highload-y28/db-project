package replication.handlers.replica

import org.pirsbd.tsdb.api.NodeDatabase
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toWalEntry

class DefaultReplicaHandler(private val db: NodeDatabase) : ReplicaHandler {
    override suspend fun apply(entry: WalEntryDto) {
        db.replay(entry.toWalEntry())
    }
}
