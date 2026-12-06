package replication.handlers.primary

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.wal.Wal

class DefaultPrimaryHandler(private val wal: Wal) : PrimaryHandler {
    override fun ack(lsn: Long) = Unit

    override suspend fun getEntry(lsn: Long): WalEntryDto? = wal.getAt(lsn)?.toDto()
}
