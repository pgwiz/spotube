# Memory / gotchas
- `loggedInFlow` starts at `false` in both host services and in plugins; reading that as
  signed-out before session restore is the login-flash bug. Use `authStateKnownFlow`.
- Plugin calls run on a single Zipline dispatcher thread: duplicate concurrent resolutions
  queue up sequentially (each up to the 15s resolve timeout). Coalesce before calling.
- `PluginManager.ziplineServices` previously started plugins sequentially and never emitted if
  one threw — a startup hang, not just slowness.
- Home caches are in-memory (cache4k) plus the new disk snapshot; invalidating on the first
  auth emission threw them away every cold start.
- No Java/Android SDK on the Muse VM: Kotlin changes here are static-verified only until CI /
  a local Android build runs `:composeApp:jvmTest` and `assembleStableDebug`.
- See root `memory.md` for the pre-existing proxy/RAM-head/buffering decisions; this branch
  does not change StreamProxy range handling or load-control durations.
