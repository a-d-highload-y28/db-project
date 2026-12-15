package org.pirsbd.tsdb.wal.operations

enum class WalOperationType(val id: UByte) {
    SERIES(0u),
    SAMPLE(1u),
    TOMBSTONE(2u),
    FLUSH(3u)
}
