package replication.handlers.primary

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.wal.Wal

class DefaultPrimaryHandler(val wal: Wal) : PrimaryHandler {
    override fun ack(lsn: Long) {
        TODO("Not yet implemented")
    }

    override suspend fun getEntry(lsn: Long): WalEntryDto? {
        wal.getAt(lsn);
    }

}
