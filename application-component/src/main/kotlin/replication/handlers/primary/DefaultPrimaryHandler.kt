package replication.handlers.primary

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.wal.Wal
import org.springframework.stereotype.Service
import replication.coordination.PrimaryNode

@Service
@PrimaryNode
class DefaultPrimaryHandler(
    private val wal: Wal,
) : PrimaryHandler {
    override suspend fun getEntry(lsn: Long): WalEntryDto? = wal.getAt(lsn)?.toDto()
}
