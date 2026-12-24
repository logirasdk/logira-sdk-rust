# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
cargo build                   # debug build
cargo build --release         # production build
cargo check                   # type-check without building
cargo test                    # run all unit tests (37 tests in logger.rs + 1 doc-test)
cargo clippy                  # lint
cargo fmt                     # format

# Run the end-to-end example (requires a valid API key)
LOGIRA_API_KEY=lgr_sandbox_<64-hex> cargo run --example consume_test
LOGIRA_API_KEY=lgr_sandbox_<64-hex> LOGIRA_ENDPOINT=http://localhost:3000 cargo run --example consume_test
```

## Architecture

The codebase is three files:

- `src/lib.rs` — public re-exports and crate-level docs
- `src/types.rs` — `LoggerConfig`, `LogEntry`, `LogiraError`
- `src/logger.rs` — all runtime logic (~1 000 lines including tests)

**Logger handle pattern:** `Logger` is a thin `Arc<LoggerInner>` wrapper. Cloning it gives another handle to the same instance (`Send + Sync`). `LoggerInner` owns the queue, background task handles, and HTTP client.

**Queue & flush lifecycle:**
1. Each log call (async) sanitizes fields, builds a `LogEntry`, and pushes to `tokio::sync::Mutex<VecDeque<LogEntry>>`.
2. A background task wakes every `flush_interval` (default 5 s) or when the queue reaches `batch_size` (via `Notify`).
3. Flush drains up to `batch_size` entries (default 20) and POSTs to `POST /v1/logs/batch` with `x-api-key` header.
4. **429**: back off for `Retry-After` seconds (capped 60 s), re-enqueue batch.
5. **Permanent 4xx (400/401/403/404/413/422)**: discard batch.
6. **Other errors**: re-enqueue batch for retry.
7. **Queue overflow (enqueue)**: oldest entry is dropped and `on_error` is called.
8. **Queue overflow (requeue after failure)**: newest entries are trimmed from the back and `on_error` is called with a count.

**Shutdown:** `shutdown()` sets `is_shutdown`, stops accepting new entries, and drains the queue with a 30-second deadline. `Drop` does a best-effort synchronous flush by spawning a dedicated OS thread (see gotcha below). A signal handler task catches SIGTERM/SIGINT and runs the same drain before `process::exit(0)`.

## Key Details

- **API key format** (validated at construction): `lgr_(sandbox|live)_[0-9a-f]{64}`
- **Sanitization limits**: message 65 536 bytes (truncated with `" [truncated]"`), level 50 chars, trace ID / service 200 chars — ASCII control chars (U+0000–U+001F, U+007F) and Unicode C1 controls (U+0080–U+009F) stripped; format chars (Cf) and line/paragraph separators (Zl/Zp) are intentionally kept
- **Level fallback**: if the sanitized level is empty (e.g. all control chars), it falls back to `"custom"` — never sent as `""`
- **trace_id empty-string normalisation**: `sanitize_str` → `""` is mapped to `None`, consistent with `service` and `hostname`
- **Environment field**: auto-read from `RUST_ENV` or `APP_ENV` at construction time only
- **Hostname**: auto-detected via the `hostname` crate
- **`on_error` callback**: `fn(&str)` function pointer (default `eprintln!`) — called for queue overflow (both enqueue and requeue paths) and unrecoverable send failures; must be cheap and non-blocking
- **`max_queue_size`**: defaults to `max(batch_size * 5, 100)`, minimum clamped to `batch_size`; overflow on enqueue drops oldest, overflow on requeue drops newest

## Security Invariants

- **`LoggerConfig::Debug` redacts the API key** — prints `"[redacted]"` instead of the real value; never derive `Debug` on `LoggerConfig` again.
- **HTTPS enforced for non-loopback endpoints** — `reqwest` is built with `https_only(true)` for any endpoint whose host is not loopback. Loopback is defined as `localhost`, `::1`, or any IP in `127.0.0.0/8` identified via `std::net::IpAddr::is_loopback()`. Hostnames that merely *start with* `"127."` (e.g. `127.example.com`) are NOT loopback and require HTTPS.
- **`is_loopback_host` must use IP parsing** — do NOT revert to `host.starts_with("127.")`, which is bypassable with hostnames like `127.example.com`.
- **API key never in the URL** — always sent as `x-api-key` request header, never in the query string or path.
- **`x-api-key` header value is validated** — `validate_api_key` only allows `lgr_(sandbox|live)_[0-9a-f]{64}`; no special characters that could cause header injection.
- **Redirect policy is `none()`** — the HTTP client will not follow redirects, preventing redirect-based key exfiltration.

## Gotchas

- **`Drop` uses a spawned OS thread, not `block_in_place`** — `block_in_place` panics on `current_thread` Tokio runtimes (the default for `#[tokio::test]`). The fix spawns a new OS thread and joins it, which works for both `current_thread` and `multi_thread` runtimes. Do not revert to `block_in_place`.
- **Multiple `Logger` instances and signal handlers** — each `Logger::new()` spawns a signal handler task. If the process creates multiple loggers, all handlers fire on SIGTERM/SIGINT; the first to call `process::exit(0)` wins and the others are terminated before draining. For applications with multiple loggers, call `shutdown()` explicitly before process exit rather than relying on signal handling.
- **`shutdown()` must be called for guaranteed delivery** — the `Drop` flush is best-effort. The `Arc::strong_count` check in `drop()` has a narrow TOCTOU window when two clones are dropped concurrently; always call `shutdown()` explicitly in production code.
- **`prepend_batch` trims the back, `enqueue` drops the front** — when a failed batch is re-queued, the newest entries (at the back) are trimmed to stay within `max_queue_size`. The overflow direction is intentionally different from `enqueue` (which drops oldest) to preserve the failed batch entries.
- **`metadata` byte check uses serialized JSON length** — the byte count is `serde_json::to_string(&m)?.len()`, matching `Buffer.byteLength(JSON.stringify(m), 'utf8')` on the server. Metadata is serialized twice per entry (once for the check, once for the HTTP request); this is intentional.
- **`sanitize_str` strips Cc-category Unicode only** — `char::is_control()` covers only the Unicode `Cc` category. Format characters (Cf, e.g. U+200B ZWSP) and line/paragraph separators (Zl/Zp, e.g. U+2028) pass through. This is intentional and documented in the function's doc-comment.
- **`environment` is captured at construction** — changes to `RUST_ENV` / `APP_ENV` after `Logger::new()` are not picked up.
- **`batch_size = 0` is clamped to 1** — `config.batch_size.clamp(1, 100)` prevents a zero batch size that would cause an infinite dequeue loop.

## Dependencies

| Crate | Purpose |
|-------|---------|
| `tokio` (rt-multi-thread, macros, time, sync, signal) | async runtime, Mutex, Notify, intervals |
| `reqwest` (json, rustls-tls) | HTTP client (rustls only — no native-tls) |
| `serde` / `serde_json` | serialisation |
| `hostname` | auto-detect hostname for log entries |
