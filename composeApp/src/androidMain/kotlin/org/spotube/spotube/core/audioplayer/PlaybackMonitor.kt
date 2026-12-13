/*
 * Copyright (C) 2026 Kingkor Roy Tirtho and Spotube Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package org.spotube.spotube.core.audioplayer

import android.os.SystemClock
import android.util.Log
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

/**
 * Local-only ExoPlayer playback monitoring.
 *
 * Structured logcat lines (tag `PlaybackMonitor`) plus an in-memory ring buffer and
 * counters a debug overlay/settings screen can render via [snapshot]. Nothing is
 * uploaded anywhere (no telemetry), and media ids (stream URLs) are only ever
 * logged as a short hash.
 */
object PlaybackMonitor {
    private const val TAG = "PlaybackMonitor"
    private const val MAX_EVENTS = 200

    data class Event(val atMs: Long, val kind: String, val detail: String)

    data class Snapshot(
        val trackStarts: Int = 0,
        val lastTrackStartLatencyMs: Long? = null,
        val bufferingEpisodes: Int = 0,
        val totalBufferingMs: Long = 0,
        val longestBufferingMs: Long = 0,
        val stalls: Int = 0,
        val errors: Int = 0,
        val lastErrorCode: String? = null,
        val errorRecoveries: Int = 0,
        val stallRecoveries: Int = 0,
        val events: List<Event> = emptyList(),
    )

    private val _snapshot = MutableStateFlow(Snapshot())
    val snapshot: StateFlow<Snapshot> = _snapshot.asStateFlow()

    private var bufferingSinceMs: Long? = null
    private var trackRequestedAtMs: Long? = null
    private var trackRequestedId: String? = null

    private fun masked(mediaId: String?): String =
        mediaId?.hashCode()?.toUInt()?.toString(16)?.take(8) ?: "none"

    @Synchronized
    private fun record(kind: String, detail: String, update: (Snapshot) -> Snapshot = { it }) {
        val now = SystemClock.elapsedRealtime()
        Log.i(TAG, "event=$kind $detail")
        val current = _snapshot.value
        _snapshot.value = update(current).copy(
            events = (current.events + Event(now, kind, detail)).takeLast(MAX_EVENTS),
        )
    }

    /** A track was requested/transitioned to; latency is measured to first READY+playing. */
    fun onTrackRequested(mediaId: String?) {
        trackRequestedAtMs = SystemClock.elapsedRealtime()
        trackRequestedId = mediaId
        record("track_requested", "media=${masked(mediaId)}")
    }

    fun onPlaybackState(stateName: String, mediaId: String?, positionMs: Long, bufferedMs: Long) {
        val now = SystemClock.elapsedRealtime()
        when (stateName) {
            "BUFFERING" -> {
                if (bufferingSinceMs == null) {
                    bufferingSinceMs = now
                    record(
                        "buffering_start",
                        "media=${masked(mediaId)} positionMs=$positionMs bufferedMs=$bufferedMs",
                    ) { it.copy(bufferingEpisodes = it.bufferingEpisodes + 1) }
                }
            }
            "READY" -> {
                bufferingSinceMs?.let { since ->
                    val duration = now - since
                    bufferingSinceMs = null
                    record("buffering_end", "media=${masked(mediaId)} durationMs=$duration") {
                        it.copy(
                            totalBufferingMs = it.totalBufferingMs + duration,
                            longestBufferingMs = maxOf(it.longestBufferingMs, duration),
                        )
                    }
                }
                trackRequestedAtMs?.let { requestedAt ->
                    if (trackRequestedId == mediaId) {
                        val latency = now - requestedAt
                        trackRequestedAtMs = null
                        record("track_started", "media=${masked(mediaId)} latencyMs=$latency") {
                            it.copy(
                                trackStarts = it.trackStarts + 1,
                                lastTrackStartLatencyMs = latency,
                            )
                        }
                    }
                }
            }
            else -> record(
                "state",
                "state=$stateName media=${masked(mediaId)} positionMs=$positionMs",
            )
        }
    }

    fun onError(errorCodeName: String, errorCode: Int, mediaId: String?, positionMs: Long) {
        record(
            "error",
            "code=$errorCodeName($errorCode) media=${masked(mediaId)} positionMs=$positionMs",
        ) { it.copy(errors = it.errors + 1, lastErrorCode = errorCodeName) }
    }

    fun onErrorRecovery(attempt: Int, mediaId: String?, positionMs: Long) {
        record("error_recovery", "attempt=$attempt media=${masked(mediaId)} positionMs=$positionMs") {
            it.copy(errorRecoveries = it.errorRecoveries + 1)
        }
    }

    fun onStall(attempt: Int, mediaId: String?, positionMs: Long, bufferedMs: Long) {
        record(
            "stall",
            "attempt=$attempt media=${masked(mediaId)} positionMs=$positionMs bufferedMs=$bufferedMs",
        ) { it.copy(stalls = it.stalls + 1, stallRecoveries = it.stallRecoveries + 1) }
    }
}
