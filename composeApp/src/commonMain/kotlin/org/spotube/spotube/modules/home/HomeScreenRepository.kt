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

package org.spotube.spotube.modules.home

import org.spotube.plugin_interfaces.plugin_apis.metadata.browse.MetadataBrowseGenre
import org.spotube.plugin_interfaces.plugin_apis.metadata.browse.MetadataBrowseItem
import org.spotube.plugin_interfaces.plugin_apis.metadata.browse.MetadataBrowseSection
import org.spotube.plugin_interfaces.plugin_apis.metadata.common.PaginationResult
import org.spotube.plugin_interfaces.plugin_apis.metadata.common.PaginationStrategy
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.stringPreferencesKey
import org.spotube.spotube.core.db.Database
import org.spotube.spotube.modules.plugin.PluginManager
import kotlinx.coroutines.flow.first
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import io.github.reactivecircus.cache4k.Cache
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch

/** Last successfully loaded home content, persisted so a cold start renders instantly from
 * cache while the plugin/network refresh runs behind it. */
@Serializable
data class HomeSnapshot(
    val pluginId: String,
    val featuredItems: List<MetadataBrowseItem>,
    val genres: List<MetadataBrowseGenre>,
    val selectedGenreId: String?,
    val browseSections: Map<String, List<MetadataBrowseSection>>)

@OptIn(ExperimentalCoroutinesApi::class)
class HomeScreenRepository(
    private val pluginManager: PluginManager,
    private val database: Database
) {
    val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())

    val plugin
        get() = pluginManager.selectedMetadataPlugin.value

    private val featuredItemCache = Cache.Builder<String, List<MetadataBrowseItem>>().build()
    private val genresCache = Cache.Builder<String, List<MetadataBrowseGenre>>().build()
    private val browseItemCache =
        Cache.Builder<Pair<String, PaginationStrategy>, PaginationResult<MetadataBrowseSection>>()
            .build()
    private val sublistItemCache =
        Cache.Builder<Pair<String, PaginationStrategy>, PaginationResult<MetadataBrowseItem>>()
            .build()

    init {
        scope.launch {
            pluginManager.selectedMetadataPlugin
                .filterNotNull()
                .flatMapLatest { it.loggedInFlow }
                .distinctUntilChanged()
                // The first emission is just the restored/current state, not a change:
                // invalidating on it threw away the caches on every cold start.
                .drop(1)
                .collect {
                    invalidateCaches()
                }
        }
    }

    fun invalidateCaches() {
        featuredItemCache.invalidateAll()
        genresCache.invalidateAll()
        browseItemCache.invalidateAll()
        sublistItemCache.invalidateAll()
        // Cached home content can be account-specific; don't render it after an auth change.
        scope.launch {
            runCatching { database.settingsDataStore.edit { it.remove(SNAPSHOT_KEY) } }
        }
    }

    suspend fun loadSnapshot(): HomeSnapshot? = runCatching {
        val json = database.settingsDataStore.data.first()[SNAPSHOT_KEY] ?: return null
        val snapshot = snapshotJson.decodeFromString<HomeSnapshot>(json)
        val selectedId = pluginManager.selectedMetadataPlugin.value?.pluginId
        // At cold start the plugin may not be selected yet; render the snapshot anyway and
        // let the refresh replace it. Once a plugin is known, never show another plugin's home.
        if (selectedId != null && selectedId != snapshot.pluginId) null else snapshot
    }.getOrNull()

    suspend fun saveSnapshot(snapshot: HomeSnapshot) {
        runCatching {
            val json = snapshotJson.encodeToString(snapshot)
            if (json.length > MAX_SNAPSHOT_CHARS) return
            database.settingsDataStore.edit { it[SNAPSHOT_KEY] = json }
        }
    }

    private companion object {
        val SNAPSHOT_KEY = stringPreferencesKey("home_snapshot_v1")
        const val MAX_SNAPSHOT_CHARS = 512_000
        val snapshotJson = Json { ignoreUnknownKeys = true }
    }

    suspend fun featuredItems() = plugin?.let { plugin ->
        featuredItemCache.get("featured_items") {
            pluginManager.withScope {
                plugin.use {
                    metadataBrowseAPI.featured()
                }
            }
        }
    }

    suspend fun genres() = plugin?.let { plugin ->
        genresCache.get("genres") {
            pluginManager.withScope {
                plugin.use {
                    metadataBrowseAPI.genres()
                }
            }
        }
    }

    suspend fun list(genreId: String, paginationStrategy: PaginationStrategy? = null) =
        plugin?.let { plugin ->
            browseItemCache.get(
                key = genreId to (paginationStrategy ?: PaginationStrategy.Offset(0, 20))
            ) {
                pluginManager.withScope {
                    plugin.use {
                        metadataBrowseAPI.list(genreId, paginationStrategy)
                    }
                }
            }
        }

    suspend fun sublist(
        genreId: String,
        parentId: String,
        paginationStrategy: PaginationStrategy? = null
    ) = plugin?.let { plugin ->
        sublistItemCache.get(
            "$genreId/$parentId" to (paginationStrategy ?: PaginationStrategy.Offset(
                0,
                20
            ))
        ) {
            pluginManager.withScope {
                plugin.use {
                    metadataBrowseAPI.sublist(genreId, parentId, paginationStrategy)
                }
            }
        }
    }
}