# Structure (relevant parts)
- `core/zipline/PluginService.kt` — plugin contract incl. `authStateKnownFlow`.
- `core/zipline/ZiplinePluginService.kt` — JS plugin lifecycle, remembered-login hint/grace.
- `modules/plugin/PluginManager.kt` — selected-plugin startup (parallel, failure-isolated).
- `modules/plugin/MetadataAuthViewModel.kt` + `modules/plugin/guard/` — login-required UI state.
- `modules/home/` — home repository (caches + disk snapshot) and view model (cache-first).
- `core/server/StreamingUrlRepository.kt` — stream URL resolution/cache/coalescing.
- `core/server/StreamProxy.kt`, `LocalServer.kt`, `CacheManager.kt`, `RamHeadBufferPool.kt` —
  local proxy, range continuation, disk/RAM-head caching (unchanged on this branch).
- `core/audioplayer/DeviceAudioPlayerQueue.kt` — queue, lookahead prefetch (bandwidth-aware).
- `androidMain/.../core/audioplayer/AudioPlayer.android.kt` — ExoPlayer, load control,
  error/stall recovery.
