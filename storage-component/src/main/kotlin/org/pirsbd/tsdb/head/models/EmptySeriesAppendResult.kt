package org.pirsbd.tsdb.head.models

import org.pirsbd.tsdb.index.SeriesRef

data class EmptySeriesAppendResult(val ref: SeriesRef, val existing: Boolean)