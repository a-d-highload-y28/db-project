package replication.coordination

import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.springframework.stereotype.Component

fun interface PrimaryNotificationSender {
    suspend fun send(notification: LsnNotification)
}

@Component
@PrimaryNode
class PrimaryPostApplyHook(
    private val awaiter: NotificationAwaiter,
    private val sender: PrimaryNotificationSender,
) {
    suspend fun afterApply(lsn: Long) {
        awaiter.notifyAndWait(lsn) {
            sender.send(LsnNotification(it))
        }
    }
}
