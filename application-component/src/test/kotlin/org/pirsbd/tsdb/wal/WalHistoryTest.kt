package org.pirsbd.tsdb.wal

import kotlin.test.*

class WalHistoryTest {
    private val cluster = "00000000-0000-0000-0000-000000000001"
    private val t1 = "00000000-0000-0000-0000-000000000011"
    private val t2 = "00000000-0000-0000-0000-000000000012"
    private val t3 = "00000000-0000-0000-0000-000000000013"
    private val root get() = TimelineDefinition(t1, null, -1)
    private fun h(active: String, lsn: Long, vararg definitions: TimelineDefinition) =
        HistorySnapshot(cluster, active, definitions.toList(), if (lsn < 0) null else WalPosition(active, lsn), true, false)

    @Test fun `same timeline compares positions not receipt acknowledgements`() {
        val authority = h(t1, 1000, root)
        listOf(999L to HistoryRelation.BEHIND, 1000L to HistoryRelation.MATCHED, 1001L to HistoryRelation.AHEAD)
            .forEach { (lsn, relation) -> assertEquals(relation, classifyHistory(h(t1, lsn, root), authority)) }
    }

    @Test fun `ancestor through fork is compatible but abandoned suffix diverges`() {
        val child = TimelineDefinition(t2, t1, 1000)
        val authority = h(t2, 1002, root, child)
        assertEquals(HistoryRelation.BEHIND, classifyHistory(h(t1, 999, root), authority))
        assertEquals(HistoryRelation.BEHIND, classifyHistory(h(t1, 1000, root), authority))
        assertEquals(HistoryRelation.DIVERGED, classifyHistory(h(t1, 1001, root), authority))
    }

    @Test fun `multi generation and empty tenure preserve inherited position`() {
        val child = TimelineDefinition(t2, t1, 1000)
        val grandchild = TimelineDefinition(t3, t2, 1000)
        val authority = h(t3, 1000, root, child, grandchild).copy(durablePosition = WalPosition(t1, 1000))
        assertEquals(HistoryRelation.MATCHED, classifyHistory(h(t1, 1000, root), authority))
        assertEquals(t1, timelineAt(authority, 1000))
        assertEquals(t3, promotionParent(authority))
        val lagging = h(t2, 990, root, child).copy(durablePosition = WalPosition(t1, 990))
        assertEquals(t1, promotionParent(lagging))
    }

    @Test fun `unknown ancestry does not prove divergence and foreign clusters stay foreign`() {
        val child = TimelineDefinition(t2, t1, 1000)
        assertEquals(HistoryRelation.UNKNOWN, classifyHistory(h(t1, 999, root), h(t2, 1001, child)))
        assertEquals(HistoryRelation.FOREIGN_CLUSTER,
            classifyHistory(h(t1, 999, root), h(t1, 999, root).copy(clusterId = t3)))
    }

    @Test fun `malformed definitions cannot manufacture common history`() {
        val invalid = listOf(
            listOf(TimelineDefinition("bad", null, -1)),
            listOf(TimelineDefinition(t1, null, 0)),
            listOf(root, TimelineDefinition(t1, null, -1)),
            listOf(TimelineDefinition(t1, t2, 0), TimelineDefinition(t2, t1, 0)),
            listOf(root, TimelineDefinition(t2, t1, 1000), TimelineDefinition(t3, t2, 999)),
        )
        invalid.forEach { definitions ->
            assertFailsWith<IllegalArgumentException> { validateHistory(h(definitions.first().id, 1001, *definitions.toTypedArray())) }
        }
        assertFailsWith<IllegalArgumentException> {
            classifyHistory(h(t1, 999, root), h(t1, 999, TimelineDefinition(t1, t2, 0)))
        }
    }

    @Test fun `durable position must identify the actual inherited timeline`() {
        val child = TimelineDefinition(t2, t1, 1000)
        assertFailsWith<IllegalArgumentException> { validateHistory(h(t2, 990, root, child)) }
        assertFailsWith<IllegalArgumentException> {
            validateHistory(h(t2, 1001, root, child).copy(durablePosition = WalPosition(t1, 1001)))
        }
    }
}
