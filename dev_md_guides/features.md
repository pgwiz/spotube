# Features (this branch)
- Remembered login: `ZiplinePluginService` persists only a boolean hint per plugin in the
  plugins DataStore (`host:last_known_logged_in:<id>`); the session itself stays in the
  plugin's own storage. Grace windows: 6s when a session is remembered, 2s otherwise, before
  settling on signed-out.
- Cache-first home: `HomeSnapshot` (featured, genres, first-genre sections, plugin id) in the
  settings DataStore, capped at 512k chars, cleared on auth change, never shown for a
  different selected plugin.
- Resolution coalescing: `StreamingUrlRepository` shares one in-flight `Deferred` per
  track+options key; cancelling one caller does not cancel the shared resolution.
- ExoPlayer recovery: max 3 error recoveries (1s/2s/4s backoff, same position) and max 3 stall
  recoveries per media item; counters reset per item / on READY.
