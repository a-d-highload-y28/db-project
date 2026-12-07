package replication.handlers.primary

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.wal.Wal
import org.springframework.stereotype.Service
import replication.coordination.NotificationAwaiter
import replication.coordination.PrimaryNode

@Service
@PrimaryNode
class DefaultPrimaryHandler(
    private val wal: Wal,
    private val awaiter: NotificationAwaiter,
) : PrimaryHandler {
    override fun ack(lsn: Long) = awaiter.onAck(lsn)

    override suspend fun getEntry(lsn: Long): WalEntryDto? = wal.getAt(lsn)?.toDto()
}
