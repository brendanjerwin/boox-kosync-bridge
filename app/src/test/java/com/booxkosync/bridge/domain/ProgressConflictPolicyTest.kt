package com.booxkosync.bridge.domain

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class ProgressConflictPolicyTest {

    private val doc = requireNotNull(BookHash.parse("59d481d168cca6267322f150c5f6a2a3"))

    private fun ts(seconds: Long): EpochSeconds = requireNotNull(EpochSeconds.ofPositive(seconds))
    private fun pct(value: Double): ProgressFraction = requireNotNull(ProgressFraction.of(value))

    private fun snap(
        percentage: Double?,
        timestamp: Long?,
        progress: String? = percentage?.let { "/body/p[${(it * 100).toInt()}]" },
        rawBody: String = """{"document":"${doc.value}","percentage":$percentage,"timestamp":$timestamp}"""
    ): ProgressSnapshot = ProgressSnapshot(
        document = doc,
        progress = progress,
        percentage = percentage?.let { pct(it) },
        timestamp = timestamp?.let { ts(it) },
        rawBody = rawBody
    )

    // -------------------------------------------------------------------------
    // Pull merge (GET /syncs/progress/{doc}) — strictly newest-timestamp-wins
    // -------------------------------------------------------------------------

    @Test
    fun resolvePullPicksServerWhenRemoteTimestampIsNewerAndDiscardsStaleLocal() {
        val remote = snap(percentage = 1.0, timestamp = 2000L)
        val local = snap(percentage = 0.92, timestamp = 1000L)

        val decision = ProgressConflictResolver.resolvePull(remote = remote, local = local)
        assertTrue(decision is PullMergeDecision.UseRemote)
        decision as PullMergeDecision.UseRemote
        assertEquals(remote, decision.winner)
        assertEquals(local, decision.staleLocalToDiscard)
    }

    @Test
    fun resolvePullPicksLocalWhenLocalTimestampIsStrictlyNewerEvenAtLowerPercent() {
        val remoteHigher = snap(percentage = 0.92, timestamp = 2000L)
        val localHigher = snap(percentage = 0.95, timestamp = 3000L)
        val forward = ProgressConflictResolver.resolvePull(remote = remoteHigher, local = localHigher)
        assertEquals(PullMergeDecision.UseLocal(winner = localHigher, supersededRemote = remoteHigher), forward)

        // Legitimate re-read: local is 15% at a newer timestamp than remote's 100%
        val remoteFinished = snap(percentage = 1.0, timestamp = 2000L)
        val localReread = snap(percentage = 0.15, timestamp = 3000L)
        val reread = ProgressConflictResolver.resolvePull(remote = remoteFinished, local = localReread)
        assertEquals(PullMergeDecision.UseLocal(winner = localReread, supersededRemote = remoteFinished), reread)
    }

    @Test
    fun resolvePullPicksRemoteWhenRemoteTimestampIsNewerEvenAtLowerPercent() {
        val remoteReread = snap(percentage = 0.25, timestamp = 3000L)
        val localOlderHigher = snap(percentage = 0.92, timestamp = 1000L)

        val decision = ProgressConflictResolver.resolvePull(remote = remoteReread, local = localOlderHigher)
        assertEquals(
            PullMergeDecision.UseRemote(winner = remoteReread, staleLocalToDiscard = localOlderHigher),
            decision
        )
    }

    @Test
    fun resolvePullTieBreaksToRemoteAndHandlesSingleSidedOrEmptyProgress() {
        val remote = snap(percentage = 1.0, timestamp = 2000L)
        val local = snap(percentage = 0.92, timestamp = 2000L)
        assertEquals(
            PullMergeDecision.UseRemote(winner = remote, staleLocalToDiscard = local),
            ProgressConflictResolver.resolvePull(remote = remote, local = local)
        )

        assertEquals(
            PullMergeDecision.UseRemote(winner = remote, staleLocalToDiscard = null),
            ProgressConflictResolver.resolvePull(remote = remote, local = null)
        )
        assertEquals(
            PullMergeDecision.UseLocal(winner = local, supersededRemote = null),
            ProgressConflictResolver.resolvePull(remote = null, local = local)
        )

        val emptySnap = snap(percentage = null, timestamp = null, progress = null, rawBody = "{}")
        assertEquals(PullMergeDecision.NoProgress, ProgressConflictResolver.resolvePull(null, null))
        assertEquals(PullMergeDecision.NoProgress, ProgressConflictResolver.resolvePull(emptySnap, null))
        assertEquals(PullMergeDecision.NoProgress, ProgressConflictResolver.resolvePull(null, emptySnap))
    }

    @Test
    fun resolvePullReturnsExplicitMissingTimestampErrorWhenEitherRecordLacksTimestamp() {
        val remoteNoTs = snap(percentage = 1.0, timestamp = null)
        val localValid = snap(percentage = 0.92, timestamp = 1000L)
        val localNoTs = snap(percentage = 0.92, timestamp = null)
        val remoteValid = snap(percentage = 1.0, timestamp = 2000L)

        val r1 = ProgressConflictResolver.resolvePull(remote = remoteNoTs, local = localValid)
        assertTrue(r1 is PullMergeDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.REMOTE, (r1 as PullMergeDecision.MissingTimestamp).origin)
        assertEquals(doc, r1.document)

        val r2 = ProgressConflictResolver.resolvePull(remote = remoteNoTs, local = null)
        assertTrue(r2 is PullMergeDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.REMOTE, (r2 as PullMergeDecision.MissingTimestamp).origin)

        val l1 = ProgressConflictResolver.resolvePull(remote = remoteValid, local = localNoTs)
        assertTrue(l1 is PullMergeDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.LOCAL, (l1 as PullMergeDecision.MissingTimestamp).origin)

        val l2 = ProgressConflictResolver.resolvePull(remote = null, local = localNoTs)
        assertTrue(l2 is PullMergeDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.LOCAL, (l2 as PullMergeDecision.MissingTimestamp).origin)
    }

    // -------------------------------------------------------------------------
    // Push conflict (PUT /syncs/progress and queue replay) — newest-timestamp-wins
    // -------------------------------------------------------------------------

    @Test
    fun resolvePushBlocksStaleOrEqualTimestampLocalAndAllowsStrictlyNewerIncludingReread() {
        val remoteFinished = snap(percentage = 1.0, timestamp = 2000L)
        val staleLocal = snap(percentage = 0.92, timestamp = 1000L)
        val tiedLocal = snap(percentage = 0.92, timestamp = 2000L)
        val newerHigherLocal = snap(percentage = 0.95, timestamp = 3000L)
        val newerRereadLocal = snap(percentage = 0.15, timestamp = 3000L)

        assertEquals(
            PushConflictDecision.KeepRemote(remote = remoteFinished, rejectedCandidate = staleLocal),
            ProgressConflictResolver.resolvePush(candidate = staleLocal, remote = remoteFinished)
        )
        assertEquals(
            PushConflictDecision.KeepRemote(remote = remoteFinished, rejectedCandidate = tiedLocal),
            ProgressConflictResolver.resolvePush(candidate = tiedLocal, remote = remoteFinished)
        )
        assertEquals(
            PushConflictDecision.PushLocal(candidate = newerHigherLocal, supersededRemote = remoteFinished),
            ProgressConflictResolver.resolvePush(candidate = newerHigherLocal, remote = remoteFinished)
        )
        // Lower percentage with strictly newer timestamp MUST push (no percentage heuristic!)
        assertEquals(
            PushConflictDecision.PushLocal(candidate = newerRereadLocal, supersededRemote = remoteFinished),
            ProgressConflictResolver.resolvePush(candidate = newerRereadLocal, remote = remoteFinished)
        )
        // Absent or empty remote allows valid timestamped local push
        assertEquals(
            PushConflictDecision.PushLocal(candidate = staleLocal, supersededRemote = null),
            ProgressConflictResolver.resolvePush(candidate = staleLocal, remote = null)
        )
        val emptyRemote = snap(percentage = null, timestamp = null, progress = null, rawBody = "{}")
        assertEquals(
            PushConflictDecision.PushLocal(candidate = staleLocal, supersededRemote = null),
            ProgressConflictResolver.resolvePush(candidate = staleLocal, remote = emptyRemote)
        )
    }

    @Test
    fun resolvePushReturnsExplicitMissingTimestampErrorForUntimestampedLocalOrRemote() {
        val localNoTs = snap(percentage = 0.92, timestamp = null)
        val remoteValid = snap(percentage = 1.0, timestamp = 2000L)
        val remoteNoTs = snap(percentage = 1.0, timestamp = null)
        val localValid = snap(percentage = 0.92, timestamp = 3000L)

        val l1 = ProgressConflictResolver.resolvePush(candidate = localNoTs, remote = remoteValid)
        assertTrue(l1 is PushConflictDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.LOCAL, (l1 as PushConflictDecision.MissingTimestamp).origin)

        val l2 = ProgressConflictResolver.resolvePush(candidate = localNoTs, remote = null)
        assertTrue(l2 is PushConflictDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.LOCAL, (l2 as PushConflictDecision.MissingTimestamp).origin)

        val r1 = ProgressConflictResolver.resolvePush(candidate = localValid, remote = remoteNoTs)
        assertTrue(r1 is PushConflictDecision.MissingTimestamp)
        assertEquals(ProgressRecordOrigin.REMOTE, (r1 as PushConflictDecision.MissingTimestamp).origin)
    }

    // -------------------------------------------------------------------------
    // Onyx sync decision — compares KOSync timestamps only (never lastAccess or %)
    // -------------------------------------------------------------------------

    @Test
    fun resolveOnyxUpdateComparesKosyncTimestampsOnlyAndRejectsMissingTimestamp() {
        val pulledFinished = snap(percentage = 1.0, timestamp = 2000L)
        val pulledReread = snap(percentage = 0.15, timestamp = 3000L)
        val olderRecord = snap(percentage = 0.99, timestamp = 1000L)
        val missingTs = snap(percentage = 1.0, timestamp = null)

        assertEquals(OnyxSyncDecision.Apply(pulledFinished), ProgressConflictResolver.resolveOnyxUpdate(pulledFinished, null))
        assertEquals(OnyxSyncDecision.Apply(pulledFinished), ProgressConflictResolver.resolveOnyxUpdate(pulledFinished, ts(1000L)))
        assertEquals(OnyxSyncDecision.Apply(pulledFinished), ProgressConflictResolver.resolveOnyxUpdate(pulledFinished, ts(2000L)))
        assertEquals(OnyxSyncDecision.Apply(pulledReread), ProgressConflictResolver.resolveOnyxUpdate(pulledReread, ts(2000L)))

        assertEquals(
            OnyxSyncDecision.SkipOlderThanSynced(incomingTimestamp = ts(1000L), syncedTimestamp = ts(2000L)),
            ProgressConflictResolver.resolveOnyxUpdate(olderRecord, ts(2000L))
        )

        val missing = ProgressConflictResolver.resolveOnyxUpdate(missingTs, ts(1000L))
        assertTrue(missing is OnyxSyncDecision.MissingTimestamp)
        assertEquals(doc, (missing as OnyxSyncDecision.MissingTimestamp).document)
    }

    // -------------------------------------------------------------------------
    // Incoming PUT timestamp resolution — never attaches fresh timestamp to stale data
    // -------------------------------------------------------------------------

    @Test
    fun resolveIncomingPutTimestampPreservesExplicitOrReplayedTimestampAndErrorsOnInvalid() {
        val lastLocal = LocalProgressFingerprint(
            progress = "/body/p[460]",
            percentage = pct(0.92),
            timestamp = ts(1000L)
        )

        // 1. Explicit valid timestamp preserved verbatim (never replaced with liveReceiveTime)
        assertEquals(
            IncomingTimestampResolution.Resolved(timestamp = ts(1000L), isOriginalOrReplayed = true),
            ProgressConflictResolver.resolveIncomingPutTimestamp(
                document = doc,
                parsedTimestamp = ParsedTimestamp.Valid(ts(1000L)),
                progress = "/body/p[460]",
                percentage = pct(0.92),
                lastLocal = lastLocal,
                liveReceiveTime = ts(5000L)
            )
        )

        // 2. Explicit invalid timestamp -> explicit error (never defaulted to liveReceiveTime)
        val invalid = ProgressConflictResolver.resolveIncomingPutTimestamp(
            document = doc,
            parsedTimestamp = ParsedTimestamp.Invalid("timestamp is null"),
            progress = "/body/p[460]",
            percentage = pct(0.92),
            lastLocal = lastLocal,
            liveReceiveTime = ts(5000L)
        )
        assertTrue(invalid is IncomingTimestampResolution.MissingOrInvalid)

        // 3. Untimestamped re-send matching lastLocal -> preserves original ts=1000 (NEVER stamps 5000!)
        assertEquals(
            IncomingTimestampResolution.Resolved(timestamp = ts(1000L), isOriginalOrReplayed = true),
            ProgressConflictResolver.resolveIncomingPutTimestamp(
                document = doc,
                parsedTimestamp = ParsedTimestamp.Absent,
                progress = "/body/p[460]",
                percentage = pct(0.92),
                lastLocal = lastLocal,
                liveReceiveTime = ts(5000L)
            )
        )

        // 4. Untimestamped re-send matching migrated v3 fingerprint (null progress, matching percentage)
        val migratedLocal = LocalProgressFingerprint(progress = null, percentage = pct(0.92), timestamp = ts(1000L))
        assertEquals(
            IncomingTimestampResolution.Resolved(timestamp = ts(1000L), isOriginalOrReplayed = true),
            ProgressConflictResolver.resolveIncomingPutTimestamp(
                document = doc,
                parsedTimestamp = ParsedTimestamp.Absent,
                progress = "/body/p[460]",
                percentage = pct(0.92),
                lastLocal = migratedLocal,
                liveReceiveTime = ts(5000L)
            )
        )

        // 5. Genuinely new live reading position (including lower-% re-read) captures liveReceiveTime once
        assertEquals(
            IncomingTimestampResolution.Resolved(timestamp = ts(5000L), isOriginalOrReplayed = false),
            ProgressConflictResolver.resolveIncomingPutTimestamp(
                document = doc,
                parsedTimestamp = ParsedTimestamp.Absent,
                progress = "/body/ch2/p[1]",
                percentage = pct(0.15),
                lastLocal = lastLocal,
                liveReceiveTime = ts(5000L)
            )
        )

        // 6. Untimestamped PUT with no lastLocal match and no usable liveReceiveTime -> explicit error
        val missing = ProgressConflictResolver.resolveIncomingPutTimestamp(
            document = doc,
            parsedTimestamp = ParsedTimestamp.Absent,
            progress = "/body/p[1]",
            percentage = pct(0.10),
            lastLocal = null,
            liveReceiveTime = null
        )
        assertTrue(missing is IncomingTimestampResolution.MissingOrInvalid)
    }

    @Test
    fun syncedBookStateAndLocalFingerprintHelpersWorkCorrectly() {
        val fp = LocalProgressFingerprint(progress = "/body/p[10]", percentage = pct(0.50), timestamp = ts(1000L))
        assertTrue(fp.matches("/body/p[10]", pct(0.50)))
        assertFalse(fp.matches("/body/p[11]", pct(0.50)))
        assertFalse(fp.matches("/body/p[10]", pct(0.55)))

        val migrated = LocalProgressFingerprint(progress = null, percentage = pct(0.92), timestamp = ts(1000L))
        assertTrue(migrated.matches("/body/any", pct(0.92)))
        assertFalse(migrated.matches("/body/any", pct(0.93)))

        val stateBoth = SyncedBookState(doc, lastRemote = snap(1.0, 2000L), lastLocal = fp)
        assertEquals(ts(2000L), stateBoth.latestSyncedTimestamp)

        val stateLocalNewer = SyncedBookState(doc, lastRemote = snap(0.5, 500L), lastLocal = fp)
        assertEquals(ts(1000L), stateLocalNewer.latestSyncedTimestamp)

        val stateEmpty = SyncedBookState(doc, lastRemote = null, lastLocal = null)
        assertNull(stateEmpty.latestSyncedTimestamp)
    }
}
