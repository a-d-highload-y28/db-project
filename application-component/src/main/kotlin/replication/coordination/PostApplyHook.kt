package replication.coordination

fun interface PostApplyHook {
    suspend fun afterApply(lsn: Long)
}
