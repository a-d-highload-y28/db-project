package org.pirsbd.tsdb.wal.mem

import org.pirsbd.tsdb.wal.operations.WalOperationType

sealed class WalEntry(val type: WalOperationType)
