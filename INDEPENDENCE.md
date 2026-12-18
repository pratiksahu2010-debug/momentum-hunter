# Independence boundary

This application is independently maintained and deployable. It has no imports from the other bot.

Loaded strategy engines: A1, A2, A5, A8.
No other engine source files are shipped in this application.
Its own orchestrator only recognizes those engines.
Its SQLite file is `/tmp/delta_momentum_hunter_state.sqlite`.
Use a separate Neon database and separate Telegram credentials for operational isolation.

The original repository is not modified by this package build.
