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

package org.spotube.spotube.core.zipline

import app.cash.zipline.ZiplineService
import org.spotube.plugin_interfaces.plugin_apis.audio.AudioAPI
import org.spotube.plugin_interfaces.plugin_apis.core.CoreAPI
import org.spotube.plugin_interfaces.plugin_apis.lyrics.LyricsAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.album.MetadataAlbumAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.artist.MetadataArtistAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.browse.MetadataBrowseAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.playlist.MetadataPlaylistAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.search.MetadataSearchAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.track.MetadataTrackAPI
import org.spotube.plugin_interfaces.plugin_apis.metadata.user.MetadataUserAPI
import org.spotube.plugin_interfaces.plugin_apis.scrobble.ScrobbleAPI
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlin.reflect.KClass

class PluginServiceScope(private val registry: Map<KClass<*>, ZiplineService>) {
    val coreAPI: CoreAPI get() = getService()
    val metadataUserAPI: MetadataUserAPI get() = getService()
    val metadataTrackAPI: MetadataTrackAPI get() = getService()
    val metadataAlbumAPI: MetadataAlbumAPI get() = getService()
    val metadataArtistAPI: MetadataArtistAPI get() = getService()
    val metadataPlaylistAPI: MetadataPlaylistAPI get() = getService()
    val metadataBrowseAPI: MetadataBrowseAPI get() = getService()
    val metadataSearchAPI: MetadataSearchAPI get() = getService()
    val audioAPI: AudioAPI get() = getService()
    val lyricsAPI: LyricsAPI get() = getService()
    val scrobbleAPI: ScrobbleAPI get() = getService()

    private inline fun <reified T : ZiplineService> getService(): T {
        return registry[T::class] as? T
            ?: error("${T::class.simpleName} is not initialized or loaded.")
    }
}

interface PluginService {
    val pluginId: String
    val loggedInFlow: StateFlow<Boolean>

    /**
     * False while the plugin may still be restoring a persisted session after start, so
     * [loggedInFlow]'s initial `false` must not be read as "logged out" yet (that reading is
     * what flashed the login prompt on every cold start for signed-in users). Services that
     * know their auth state immediately keep the default.
     */
    val authStateKnownFlow: StateFlow<Boolean> get() = MutableStateFlow(true)

    suspend fun start()
    suspend fun stop()
    suspend fun <T> use(block: suspend PluginServiceScope.() -> T): T
}