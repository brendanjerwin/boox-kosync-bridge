package com.booxkosync.bridge.domain

/**
 * Origin of a KOSync progress record participating in conflict resolution.
 */
enum class ProgressRecordOrigin {
    LOCAL,
    REMOTE
}

/**
 * Tri-state parse result for the JSON `"timestamp"` field on a KOSync progress body.
 *
 * Distinguishes an explicitly invalid `"timestamp"` (e.g., `null`, `0`, negative,
 * or non-numeric) from an omitted key (as sent by standard KOReader/Kobalt live
 * `PUT /syncs/progress` requests, which carry no client timestamp on the wire).
 */
sealed class ParsedTimestamp {
    data class Valid(val value: EpochSeconds) : ParsedTimestamp()
    data object Absent : ParsedTimestamp()
    data class Invalid(val detail: String) : ParsedTimestamp()
}

/**
 * Pure domain KOSync progress snapshot evaluated by [ProgressConflictResolver].
 *
 * [timestamp] is strictly the record's own authoritative Unix-second timestamp —
 * NEVER synthesized from wall-clock `now` when absent. A `null` timestamp on a
 * record carrying reading state causes [ProgressConflictResolver] to emit an
 * explicit `MissingTimestamp` error rather than falling back to percentage,
 * arrival order, or `now`.
 */
data class ProgressSnapshot(
    val document: BookHash,
    val progress: String?,
    val percentage: ProgressFraction?,
    val timestamp: EpochSeconds?,
    val rawBody: String
) {
    /** True when the record carries actual reading state (not an empty/absent server row). */
    val hasProgressState: Boolean
        get() = percentage != null || !progress.isNullOrBlank()
}

/**
 * Fingerprint of the last local reading position observed from the device for a
 * document, retaining the original [EpochSeconds] timestamp when that position
 * was first captured.
 *
 * Prevents re-sending unchanged stale local state (e.g. an untimestamped Kobalt
 * `PUT` repeating an old `92%` position) from ever receiving a fresh timestamp.
 */
data class LocalProgressFingerprint(
    val progress: String?,
    val percentage: ProgressFraction?,
    val timestamp: EpochSeconds
) {
    fun matches(progress: String?, percentage: ProgressFraction?): Boolean {
        return if (this.progress != null) {
            this.progress == progress && this.percentage == percentage
        } else {
            // Migrated v3 rows had percentage + timestamp without xpointer string.
            this.percentage != null && this.percentage == percentage
        }
    }
}

/**
 * Persisted timestamped sync state for a single document.
 */
data class SyncedBookState(
    val document: BookHash,
    val lastRemote: ProgressSnapshot?,
    val lastLocal: LocalProgressFingerprint?
) {
    val latestSyncedTimestamp: EpochSeconds?
        get() {
            val r = lastRemote?.timestamp
            val l = lastLocal?.timestamp
            return when {
                r != null && l != null -> if (r >= l) r else l
                r != null -> r
                else -> l
            }
        }
}

/**
 * Domain persistence port for per-document timestamped KOSync sync state.
 */
interface ProgressSyncStateStore {
    fun getState(document: BookHash): SyncedBookState?

    /**
     * Records an observed authoritative remote [snapshot] iff it carries a usable
     * timestamp that is at least as new as any previously recorded remote timestamp.
     */
    fun recordRemote(snapshot: ProgressSnapshot)

    /**
     * Records a local reading fingerprint iff its timestamp is at least as new as
     * any previously recorded local fingerprint.
     */
    fun recordLocal(document: BookHash, local: LocalProgressFingerprint)
}

/**
 * Pure domain outcome for resolving the timestamp of an incoming `PUT /syncs/progress`.
 */
sealed class IncomingTimestampResolution {
    data class Resolved(
        val timestamp: EpochSeconds,
        /**
         * True when the timestamp came from an explicit client `"timestamp"` field
         * or was preserved from a matching previously-observed local position
         * (meaning the payload may be stale relative to unseen remote updates).
         */
        val isOriginalOrReplayed: Boolean
    ) : IncomingTimestampResolution()

    data class MissingOrInvalid(val detail: String) : IncomingTimestampResolution()
}

/**
 * Pure domain decision for pulling progress (`GET /syncs/progress/{doc}`).
 *
 * Strictly newest-timestamp-wins: compares only the records' own [EpochSeconds]
 * timestamps — never percentage, arrival order, or local-vs-remote origin.
 */
sealed class PullMergeDecision {
    /** Remote record has the newer (or equal) timestamp — serve remote and discard any stale local queue entry. */
    data class UseRemote(
        val winner: ProgressSnapshot,
        val staleLocalToDiscard: ProgressSnapshot?
    ) : PullMergeDecision()

    /** Local queued record has a strictly newer timestamp than remote — serve local preserving its original timestamp. */
    data class UseLocal(
        val winner: ProgressSnapshot,
        val supersededRemote: ProgressSnapshot?
    ) : PullMergeDecision()

    /** Neither remote nor local holds any reading state for this document. */
    data object NoProgress : PullMergeDecision()

    /**
     * A record carrying reading state arrived without a usable timestamp —
     * explicit domain error, NEVER silently defaulted to `now`.
     */
    data class MissingTimestamp(
        val origin: ProgressRecordOrigin,
        val document: BookHash,
        val detail: String
    ) : PullMergeDecision()
}

/**
 * Pure domain decision for pushing progress (`PUT /syncs/progress` or queue replay).
 *
 * Strictly newest-timestamp-wins: pushes [candidate] ONLY when its own timestamp
 * is strictly newer than [remote]'s timestamp (or when [remote] has no progress).
 * Never pushes stale data that the upstream server would re-stamp with `now`.
 */
sealed class PushConflictDecision {
    data class PushLocal(
        val candidate: ProgressSnapshot,
        val supersededRemote: ProgressSnapshot?
    ) : PushConflictDecision()

    data class KeepRemote(
        val remote: ProgressSnapshot,
        val rejectedCandidate: ProgressSnapshot
    ) : PushConflictDecision()

    data class MissingTimestamp(
        val origin: ProgressRecordOrigin,
        val document: BookHash,
        val detail: String
    ) : PushConflictDecision()
}

/**
 * Pure domain decision for updating the local Onyx library database.
 *
 * Compares ONLY KOSync [EpochSeconds] timestamps (never Onyx's file-open
 * `lastAccess` timestamp, which advances whenever a user taps a book to open it,
 * and never percentage comparisons).
 */
sealed class OnyxSyncDecision {
    data class Apply(val record: ProgressSnapshot) : OnyxSyncDecision()
    data class SkipOlderThanSynced(
        val incomingTimestamp: EpochSeconds,
        val syncedTimestamp: EpochSeconds
    ) : OnyxSyncDecision()

    data class MissingTimestamp(val document: BookHash, val detail: String) : OnyxSyncDecision()
}

/**
 * Pure, side-effect-free KOSync timestamp conflict resolver.
 *
 * Rules:
 * - Newest [EpochSeconds] timestamp always wins in both pull and push directions.
 * - Never uses percentage comparison (legitimate re-reads at a lower percentage
 *   with a newer timestamp win cleanly).
 * - Never attaches a fresh timestamp to stale/replayed data.
 * - Treats missing or invalid timestamps as an explicit domain error, never a
 *   silent default to `now`.
 */
object ProgressConflictResolver {

    fun resolvePull(
        remote: ProgressSnapshot?,
        local: ProgressSnapshot?
    ): PullMergeDecision {
        val activeRemote = remote?.takeIf { it.hasProgressState }
        val activeLocal = local?.takeIf { it.hasProgressState }

        if (activeRemote == null && activeLocal == null) {
            return PullMergeDecision.NoProgress
        }

        if (activeRemote != null && activeRemote.timestamp == null) {
            return PullMergeDecision.MissingTimestamp(
                origin = ProgressRecordOrigin.REMOTE,
                document = activeRemote.document,
                detail = "Remote KOSync progress for ${activeRemote.document.shortLabel()} arrived without a usable timestamp"
            )
        }
        if (activeLocal != null && activeLocal.timestamp == null) {
            return PullMergeDecision.MissingTimestamp(
                origin = ProgressRecordOrigin.LOCAL,
                document = activeLocal.document,
                detail = "Local queued KOSync progress for ${activeLocal.document.shortLabel()} has no usable timestamp"
            )
        }

        if (activeRemote == null) {
            return PullMergeDecision.UseLocal(winner = activeLocal!!, supersededRemote = null)
        }
        if (activeLocal == null) {
            return PullMergeDecision.UseRemote(winner = activeRemote, staleLocalToDiscard = null)
        }

        val remoteTs = activeRemote.timestamp!!
        val localTs = activeLocal.timestamp!!
        return if (localTs > remoteTs) {
            PullMergeDecision.UseLocal(winner = activeLocal, supersededRemote = activeRemote)
        } else {
            PullMergeDecision.UseRemote(winner = activeRemote, staleLocalToDiscard = activeLocal)
        }
    }

    fun resolvePush(
        candidate: ProgressSnapshot,
        remote: ProgressSnapshot?
    ): PushConflictDecision {
        if (candidate.timestamp == null) {
            return PushConflictDecision.MissingTimestamp(
                origin = ProgressRecordOrigin.LOCAL,
                document = candidate.document,
                detail = "Local KOSync progress for ${candidate.document.shortLabel()} has no usable timestamp"
            )
        }

        val activeRemote = remote?.takeIf { it.hasProgressState }
            ?: return PushConflictDecision.PushLocal(candidate = candidate, supersededRemote = null)

        val remoteTs = activeRemote.timestamp ?: return PushConflictDecision.MissingTimestamp(
            origin = ProgressRecordOrigin.REMOTE,
            document = activeRemote.document,
            detail = "Remote KOSync progress for ${activeRemote.document.shortLabel()} arrived without a usable timestamp"
        )

        return if (candidate.timestamp > remoteTs) {
            PushConflictDecision.PushLocal(candidate = candidate, supersededRemote = activeRemote)
        } else {
            PushConflictDecision.KeepRemote(remote = activeRemote, rejectedCandidate = candidate)
        }
    }

    fun resolveOnyxUpdate(
        incoming: ProgressSnapshot,
        lastSyncedTimestamp: EpochSeconds?
    ): OnyxSyncDecision {
        val incomingTs = incoming.timestamp ?: return OnyxSyncDecision.MissingTimestamp(
            document = incoming.document,
            detail = "Cannot apply KOSync progress for ${incoming.document.shortLabel()} to Onyx without a usable timestamp"
        )
        if (lastSyncedTimestamp != null && incomingTs < lastSyncedTimestamp) {
            return OnyxSyncDecision.SkipOlderThanSynced(
                incomingTimestamp = incomingTs,
                syncedTimestamp = lastSyncedTimestamp
            )
        }
        return OnyxSyncDecision.Apply(incoming)
    }

    /**
     * Resolves the authoritative event timestamp of an incoming `PUT /syncs/progress`.
     *
     * - Explicit valid `"timestamp"` -> preserved verbatim.
     * - Explicit invalid `"timestamp"` (null / `<= 0` / non-numeric) -> explicit error.
     * - Omitted `"timestamp"` (standard KOReader/Kobalt live PUT wire format):
     *   - If `(progress, percentage)` matches [lastLocal], reuses [lastLocal.timestamp]
     *     so re-sent stale state NEVER receives a fresh timestamp.
     *   - Otherwise records [liveReceiveTime] once as the capture time of the new live
     *     reading event (requiring [liveReceiveTime] to be a positive [EpochSeconds]).
     */
    fun resolveIncomingPutTimestamp(
        document: BookHash,
        parsedTimestamp: ParsedTimestamp,
        progress: String?,
        percentage: ProgressFraction?,
        lastLocal: LocalProgressFingerprint?,
        liveReceiveTime: EpochSeconds?
    ): IncomingTimestampResolution {
        return when (parsedTimestamp) {
            is ParsedTimestamp.Valid ->
                IncomingTimestampResolution.Resolved(
                    timestamp = parsedTimestamp.value,
                    isOriginalOrReplayed = true
                )

            is ParsedTimestamp.Invalid ->
                IncomingTimestampResolution.MissingOrInvalid(
                    "Invalid KOSync timestamp for ${document.shortLabel()}: ${parsedTimestamp.detail}"
                )

            ParsedTimestamp.Absent -> {
                if (lastLocal != null && lastLocal.matches(progress, percentage)) {
                    IncomingTimestampResolution.Resolved(
                        timestamp = lastLocal.timestamp,
                        isOriginalOrReplayed = true
                    )
                } else if (liveReceiveTime != null) {
                    IncomingTimestampResolution.Resolved(
                        timestamp = liveReceiveTime,
                        isOriginalOrReplayed = false
                    )
                } else {
                    IncomingTimestampResolution.MissingOrInvalid(
                        "Missing usable timestamp for ${document.shortLabel()}"
                    )
                }
            }
        }
    }
}
