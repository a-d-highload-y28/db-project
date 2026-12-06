package replication.handlers.primary

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

interface PrimaryHandler {
    fun ack(lsn: Long)

    suspend fun getEntry(lsn: Long): WalEntryDto?
}
