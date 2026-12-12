# Changelog
## muse/spotube-playback-startup (unreleased)
- Startup: selected plugins now start concurrently and one failing plugin no longer leaves
  every guarded screen hanging on Loading.
- Login: host-side remembered-login hint (boolean only) seeds signed-in state while the plugin
  restores its persisted session; auth is tri-state (`authStateKnownFlow`) so the login prompt
  cannot flash before the real state is known.
- Home: persisted snapshot renders cache-first on cold start, featured+genres load in parallel,
  stale content is kept during refresh/failure, and caches are no longer invalidated by the
  first auth emission.
- Track start: concurrent stream resolutions for the same track are coalesced into one plugin
  call (proxy + prefetch + retries previously queued sequential resolutions).
- Playback hangs (Android/ExoPlayer): bounded error recovery (re-prepare at position, backoff)
  and a ~15s stall watchdog that re-requests the stream instead of buffering forever.
