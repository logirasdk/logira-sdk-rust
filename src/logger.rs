use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

use crate::types::{BatchPayload, LogEntry, LoggerConfig, LogiraError};

// ─── constants ────────────────────────────────────────────────────────────────

const MESSAGE_MAX_BYTES: usize = 65_536;
const MESSAGE_TRUNCATION_SUFFIX: &str = " [truncated]";
const LEVEL_MAX_CHARS: usize = 50;
const TRACE_ID_MAX_CHARS: usize = 200;
const SERVICE_MAX_CHARS: usize = 200;
const RETRY_AFTER_CAP_MS: u64 = 60_000;
/// Hard client-side cap matching the highest plan's `max_metadata_bytes` limit.
/// Oversized metadata is dropped before it can produce a 413 response.
const METADATA_MAX_BYTES: usize = 65_536;
const RETRY_AFTER_DEFAULT_MS: u64 = 5_000;
const SHUTDOWN_DRAIN_TIMEOUT_SECS: u64 = 30;
const HTTP_TIMEOUT_SECS: u64 = 10;

/// 4xx status codes that are "permanent" — do not requeue the batch.
const PERMANENT_ERROR_CODES: &[u16] = &[400, 401, 403, 404, 413, 422];

// ─── inner state ──────────────────────────────────────────────────────────────

pub(crate) struct LoggerInner {
    api_key: String,
    batch_size: usize,
    max_queue_size: usize,
    endpoint_batch: String,
    hostname: Option<String>,
    environment: Option<String>,
    service: Option<String>,
    on_error: fn(&str),

    queue: Mutex<VecDeque<LogEntry>>,
    is_shutdown: AtomicBool,
    /// Unix epoch milliseconds before which 429 retries are blocked.
    retry_blocked_until: AtomicU64,
    /// Notified when new entries arrive so the background task can wake early.
    wake: Arc<Notify>,

    client: reqwest::Client,
}

impl LoggerInner {
    fn new(config: LoggerConfig) -> Result<Arc<Self>, LogiraError> {
        validate_api_key(&config.api_key)?;
        validate_endpoint(&config.endpoint)?;

        let batch_size = config.batch_size.clamp(1, 100);
        let flush_interval = config.flush_interval.max(Duration::from_millis(100));
        let max_queue_size = config
            .max_queue_size
            .unwrap_or_else(|| (batch_size * 5).max(100))
            .max(batch_size); // guard against max_queue_size < batch_size or 0
        let on_error: fn(&str) = config.on_error.unwrap_or(default_on_error);

        // Sanitize optional string fields; treat all-control-char inputs as absent.
        let service = config.service.and_then(|s| {
            let s = sanitize_str(&s, SERVICE_MAX_CHARS);
            if s.is_empty() { None } else { Some(s) }
        });

        let endpoint_batch = format!(
            "{}/v1/logs/batch",
            config.endpoint.trim_end_matches('/')
        );

        let hostname = hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .and_then(|h| {
                let h = sanitize_str(&h, 253); // RFC 1035 max hostname length
                if h.is_empty() { None } else { Some(h) }
            });

        let environment = std::env::var("RUST_ENV")
            .ok()
            .or_else(|| std::env::var("APP_ENV").ok())
            .and_then(|e| {
                let e = sanitize_str(&e, 100);
                if e.is_empty() { None } else { Some(e) }
            });

        // Allow plain HTTP only for loopback endpoints (localhost / 127.x / ::1).
        // All other endpoints are restricted to HTTPS so the API key is never
        // transmitted in the clear.  The warning below (fired after construction)
        // handles the case where the user deliberately sets a non-loopback HTTP
        // endpoint — the connection will be refused by reqwest.
        let allow_http = {
            let url = config.endpoint.parse::<reqwest::Url>().ok();
            url.map(|u| is_loopback_host(u.host_str().unwrap_or("")))
                .unwrap_or(false)
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .redirect(reqwest::redirect::Policy::none())
            .https_only(!allow_http)
            .use_rustls_tls()
            .build()
            .map_err(|e| LogiraError::InvalidEndpoint(e.to_string()))?;

        let inner = Arc::new(Self {
            api_key: config.api_key,
            batch_size,
            max_queue_size,
            endpoint_batch,
            hostname,
            environment,
            service,
            on_error,
            queue: Mutex::new(VecDeque::new()),
            is_shutdown: AtomicBool::new(false),
            retry_blocked_until: AtomicU64::new(0),
            wake: Arc::new(Notify::new()),
            client,
        });

        // Warn for non-loopback plain-HTTP endpoints.  Such endpoints have
        // `https_only` enforced above, so actual requests will fail — this
        // message helps the caller understand why.
        if is_plaintext_http_endpoint(&config.endpoint) {
            (on_error)(
                "logira: endpoint uses plain HTTP on a non-loopback host; \
                 HTTPS is required for non-local endpoints. \
                 Requests will fail until you switch to https://.",
            );
        }

        // Spawn the background flush task.
        {
            let weak = Arc::downgrade(&inner);
            let interval = flush_interval;
            let wake = Arc::clone(&inner.wake);
            tokio::spawn(async move {
                background_flush_task(weak, interval, wake).await;
            });
        }

        // Spawn signal handler task.
        {
            let weak = Arc::downgrade(&inner);
            tokio::spawn(async move {
                signal_handler_task(weak).await;
            });
        }

        Ok(inner)
    }

    /// Enqueue a log entry. Drops the oldest entry when the queue is full.
    async fn enqueue(&self, entry: LogEntry) {
        if self.is_shutdown.load(Ordering::Acquire) {
            return;
        }
        // Hold the lock only for the queue mutation; compute flags and release
        // before calling notify_one() or the error callback so that:
        //  • the background task can immediately acquire the lock after waking, and
        //  • a slow or panicking on_error callback cannot block other enqueuers.
        let (overflowed, should_wake) = {
            let mut q = self.queue.lock().await;
            let overflowed = q.len() >= self.max_queue_size;
            if overflowed {
                q.pop_front();
            }
            q.push_back(entry);
            let should_wake = q.len() >= self.batch_size;
            (overflowed, should_wake)
            // MutexGuard dropped here — lock released.
        };
        if should_wake {
            self.wake.notify_one();
        }
        if overflowed {
            self.emit_error("logira: queue overflow — oldest log entry dropped");
        }
    }

    /// Flush everything currently in the queue.
    ///
    /// During shutdown: always continues draining regardless of errors.
    /// Outside shutdown: stops on first transient error or retry backoff.
    pub(crate) async fn flush_all(&self, during_shutdown: bool) {
        loop {
            let batch = self.dequeue_batch(self.batch_size).await;
            if batch.is_empty() {
                return;
            }
            if !during_shutdown && self.is_retry_blocked() {
                self.prepend_batch(batch).await;
                return;
            }
            let success = self.send_batch(&batch, during_shutdown).await;
            if !success && !during_shutdown {
                self.prepend_batch(batch).await;
                return;
            }
        }
    }

    /// Take up to `n` entries from the front of the queue.
    async fn dequeue_batch(&self, n: usize) -> Vec<LogEntry> {
        let mut q = self.queue.lock().await;
        let take = n.min(q.len());
        q.drain(..take).collect()
    }

    /// Push entries back onto the front of the queue (failed-batch requeue).
    ///
    /// If prepending would exceed `max_queue_size`, the excess newest entries
    /// are trimmed from the back (oldest-first ordering is preserved at the front).
    /// Any trimmed entries are reported via `emit_error`.
    async fn prepend_batch(&self, mut batch: Vec<LogEntry>) {
        let dropped = {
            let mut q = self.queue.lock().await;
            // Reverse so that the original order is preserved at the front.
            batch.reverse();
            for entry in batch {
                q.push_front(entry);
            }
            // Trim the tail if the requeue pushed us over capacity, counting drops.
            let mut count = 0usize;
            while q.len() > self.max_queue_size {
                q.pop_back();
                count += 1;
            }
            count
            // MutexGuard dropped here — lock released before emit_error.
        };
        if dropped > 0 {
            self.emit_error(&format!(
                "logira: queue overflow during requeue — {dropped} newest log entr{} dropped",
                if dropped == 1 { "y" } else { "ies" },
            ));
        }
    }

    /// Call the error callback, catching any panic so a buggy callback cannot
    /// kill the caller's task or the background flush task.
    #[inline]
    fn emit_error(&self, msg: &str) {
        let cb = self.on_error;
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(msg)));
    }

    /// Return `true` if 429 retry backoff is currently active.
    fn is_retry_blocked(&self) -> bool {
        let blocked_until = self.retry_blocked_until.load(Ordering::Acquire);
        blocked_until != 0 && now_ms() < blocked_until
    }

    /// POST a batch to the API.
    ///
    /// Returns `true` when the batch was delivered or permanently rejected
    /// (caller should NOT requeue). Returns `false` on transient failure.
    pub(crate) async fn send_batch(&self, batch: &[LogEntry], during_shutdown: bool) -> bool {
        if batch.is_empty() {
            return true;
        }

        // Respect 429 backoff unless we are shutting down.
        if !during_shutdown && self.is_retry_blocked() {
            return false;
        }

        let payload = BatchPayload { logs: batch };
        let result = self
            .client
            .post(&self.endpoint_batch)
            .header("x-api-key", &self.api_key)
            .json(&payload)
            .send()
            .await;

        match result {
            Err(e) => {
                self.emit_error(&format!("logira: HTTP request failed: {e}"));
                false
            }
            Ok(resp) => {
                let status = resp.status().as_u16();
                // Extract everything needed from the response before dropping it
                // so the connection is returned to the pool as early as possible.
                let retry_after_ms = if status == 429 {
                    parse_retry_after(&resp)
                } else {
                    None
                };
                drop(resp);

                if status == 429 && !during_shutdown {
                    let delay_ms = retry_after_ms
                        .unwrap_or(RETRY_AFTER_DEFAULT_MS)
                        .min(RETRY_AFTER_CAP_MS);
                    self.retry_blocked_until
                        .store(now_ms() + delay_ms, Ordering::Release);
                    self.emit_error(&format!(
                        "logira: rate limited (429), backing off for {delay_ms}ms"
                    ));
                    false
                } else if PERMANENT_ERROR_CODES.contains(&status) {
                    self.emit_error(&format!(
                        "logira: permanent error {status} — batch discarded"
                    ));
                    // Return true: batch is "handled" (dropped), not requeued.
                    true
                } else if status >= 400 {
                    self.emit_error(&format!("logira: unexpected server error {status}"));
                    false
                } else {
                    true
                }
            }
        }
    }

    /// Build a `LogEntry` from raw inputs, applying all sanitization rules.
    fn build_entry(
        &self,
        level: &str,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) -> LogEntry {
        let metadata = metadata.and_then(|m| {
            // Reject metadata that would exceed the server's hard cap to avoid
            // wasting a network round-trip on a guaranteed 413 response.
            match serde_json::to_string(&m) {
                Ok(s) if s.len() <= METADATA_MAX_BYTES => Some(m),
                Ok(s) => {
                    self.emit_error(&format!(
                        "logira: metadata too large ({} bytes, max {METADATA_MAX_BYTES}) — dropped",
                        s.len()
                    ));
                    None
                }
                Err(e) => {
                    self.emit_error(&format!("logira: metadata serialization failed: {e} — dropped"));
                    None
                }
            }
        });
        let level = {
            let s = sanitize_str(level, LEVEL_MAX_CHARS);
            if s.is_empty() { "custom".to_string() } else { s }
        };
        LogEntry {
            level,
            message: truncate_message(message),
            metadata,
            environment: self.environment.clone(),
            service: self.service.clone(),
            hostname: self.hostname.clone(),
            trace_id: trace_id
                .map(|t| sanitize_str(t, TRACE_ID_MAX_CHARS))
                .filter(|t| !t.is_empty()),
        }
    }
}

// ─── background tasks ─────────────────────────────────────────────────────────

async fn background_flush_task(
    weak: std::sync::Weak<LoggerInner>,
    interval: Duration,
    wake: Arc<Notify>,
) {
    loop {
        // Wait until the interval elapses OR a batch-full notification arrives.
        // `wake` is an Arc<Notify> independent of the LoggerInner Arc, so we can
        // hold it here without preventing the logger from being garbage-collected.
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = wake.notified() => {}
        }

        let inner = match weak.upgrade() {
            Some(i) => i,
            None => return, // Logger dropped — exit task.
        };

        if inner.is_shutdown.load(Ordering::Acquire) {
            return;
        }

        // Drain all ready batches (non-shutdown, honours retry backoff).
        // Looping here means a single notify_one() wakeup flushes everything
        // that accumulated since the last tick, not just one batch.
        loop {
            if inner.is_shutdown.load(Ordering::Acquire) {
                return;
            }
            let batch = inner.dequeue_batch(inner.batch_size).await;
            if batch.is_empty() {
                break;
            }
            let ok = inner.send_batch(&batch, false).await;
            if !ok {
                inner.prepend_batch(batch).await;
                break; // transient failure — back off until next tick
            }
        }
        // `inner` Arc dropped here — does not prevent logger GC between ticks.
    }
}

#[cfg(unix)]
async fn signal_handler_task(weak: std::sync::Weak<LoggerInner>) {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sigterm = signal(SignalKind::terminate()).ok();

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = async {
            if let Some(sig) = sigterm.as_mut() {
                sig.recv().await;
            } else {
                std::future::pending::<()>().await;
            }
        } => {}
    }

    drain_and_exit(weak).await;
}

#[cfg(not(unix))]
async fn signal_handler_task(weak: std::sync::Weak<LoggerInner>) {
    let _ = tokio::signal::ctrl_c().await;
    drain_and_exit(weak).await;
}

async fn drain_and_exit(weak: std::sync::Weak<LoggerInner>) {
    if let Some(inner) = weak.upgrade() {
        let already_draining = inner.is_shutdown.swap(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(SHUTDOWN_DRAIN_TIMEOUT_SECS);
        if !already_draining {
            // We won the race — perform the drain ourselves.
            loop {
                if Instant::now() >= deadline {
                    break;
                }
                let batch = inner.dequeue_batch(inner.batch_size).await;
                if batch.is_empty() {
                    break;
                }
                inner.send_batch(&batch, true).await;
            }
        } else {
            // Logger::shutdown() is already draining.  Poll until the queue is
            // empty (or the deadline expires) so we don't exit while that drain
            // is mid-flight and discard entries that have not yet been sent.
            loop {
                if Instant::now() >= deadline {
                    break;
                }
                let q_len = inner.queue.lock().await.len();
                if q_len == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    std::process::exit(0);
}

// ─── public Logger handle ─────────────────────────────────────────────────────

/// A cheap-to-clone, thread-safe handle to the Logira logger.
///
/// Cloning a `Logger` gives you another handle to the **same** underlying
/// logger instance — all clones share the same queue and background task.
#[derive(Clone)]
pub struct Logger {
    inner: Arc<LoggerInner>,
}

// `Logger` wraps `Arc<LoggerInner>`.  All fields of `LoggerInner` are
// `Send + Sync` (Mutex, AtomicBool, AtomicU64, Notify, reqwest::Client,
// fn(&str)) so `Arc<LoggerInner>: Send + Sync` and `Logger` inherits both
// automatically — no unsafe impl needed.

impl Logger {
    /// Create a new `Logger` from the given configuration.
    ///
    /// # Errors
    ///
    /// Returns [`LogiraError::InvalidApiKey`] if the API key does not match the
    /// required format (`lgr_(sandbox|live)_[0-9a-f]{64}`), or
    /// [`LogiraError::InvalidEndpoint`] if the endpoint is not a valid
    /// http/https URL.
    ///
    /// # Panics
    ///
    /// This function **must** be called from within a Tokio runtime context
    /// because it spawns background tasks.
    pub fn new(config: LoggerConfig) -> Result<Self, LogiraError> {
        let inner = LoggerInner::new(config)?;
        Ok(Self { inner })
    }

    // ─── named level helpers ─────────────────────────────────────────────────

    /// Log an `info`-level message.
    pub async fn info(
        &self,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) {
        self.log("info", message, metadata, trace_id).await;
    }

    /// Log a `warn`-level message.
    pub async fn warn(
        &self,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) {
        self.log("warn", message, metadata, trace_id).await;
    }

    /// Log an `error`-level message.
    pub async fn error(
        &self,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) {
        self.log("error", message, metadata, trace_id).await;
    }

    /// Log a `debug`-level message.
    pub async fn debug(
        &self,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) {
        self.log("debug", message, metadata, trace_id).await;
    }

    /// Log a message with an arbitrary level string.
    ///
    /// The level value is sanitized: non-printable ASCII characters are stripped
    /// and the string is capped at 50 characters.
    pub async fn custom(
        &self,
        level: &str,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) {
        self.log(level, message, metadata, trace_id).await;
    }

    /// Flush all buffered entries to the API immediately (best-effort).
    ///
    /// If the server is unreachable the queue is not fully drained; the
    /// background task will retry on the next tick.
    pub async fn flush(&self) {
        self.inner.flush_all(false).await;
    }

    /// Gracefully shut down the logger.
    ///
    /// Sets the shutdown flag, stops accepting new log entries, and drains the
    /// queue to the API with a 30-second deadline.  Any un-sent entries after
    /// the deadline are discarded.
    pub async fn shutdown(&self) {
        self.inner.is_shutdown.store(true, Ordering::Release);
        let deadline = Instant::now() + Duration::from_secs(SHUTDOWN_DRAIN_TIMEOUT_SECS);
        loop {
            if Instant::now() >= deadline {
                break;
            }
            let batch = self.inner.dequeue_batch(self.inner.batch_size).await;
            if batch.is_empty() {
                break;
            }
            self.inner.send_batch(&batch, true).await;
        }
    }

    /// Internal: build and enqueue a log entry.
    async fn log(
        &self,
        level: &str,
        message: &str,
        metadata: Option<Value>,
        trace_id: Option<&str>,
    ) {
        let entry = self.inner.build_entry(level, message, metadata, trace_id);
        self.inner.enqueue(entry).await;
    }
}

impl Drop for Logger {
    /// Best-effort synchronous flush on the last clone being dropped.
    ///
    /// If the logger was already shut down via [`Logger::shutdown`] this is a
    /// no-op.  Panics inside the flush are caught and silenced.
    fn drop(&mut self) {
        // Skip if other clones still exist.
        if Arc::strong_count(&self.inner) > 1 {
            return;
        }
        if self.inner.is_shutdown.load(Ordering::Acquire) {
            return;
        }

        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => {
                    // We are inside a Tokio runtime.  `block_on` cannot be
                    // called from within an async context, and `block_in_place`
                    // panics on `current_thread` runtimes (the default for
                    // `#[tokio::test]`).  Spawning a dedicated OS thread and
                    // joining it works for both runtime flavours without risk
                    // of panic.
                    let inner = Arc::clone(&self.inner);
                    let _ = std::thread::spawn(move || {
                        handle.block_on(async { inner.flush_all(true).await });
                    })
                    .join();
                }
                Err(_) => {
                    // No runtime — build a temporary single-threaded one.
                    if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        rt.block_on(async {
                            self.inner.flush_all(true).await;
                        });
                    }
                }
            }
        }));
    }
}

// ─── helpers ──────────────────────────────────────────────────────────────────

/// Strip non-printable characters from `s` and cap at `max` *characters* (not bytes).
///
/// Exactly what is stripped:
/// - ASCII controls U+0000–U+001F and U+007F (DEL)
/// - Unicode Cc controls U+0080–U+009F (C1 range, includes U+0085 NEL)
///
/// What is kept (intentionally):
/// - Printable ASCII (U+0021–U+007E) and ASCII space (U+0020)
/// - All non-ASCII, non-Cc Unicode, including format chars (Cf) such as
///   U+200B ZWSP and line/paragraph separators (Zl/Zp) such as U+2028.
///   These are rare in practice and their presence on the server is harmless.
pub(crate) fn sanitize_str(s: &str, max: usize) -> String {
    let cleaned: String = s
        .chars()
        .filter(|c| c.is_ascii_graphic() || *c == ' ' || (!c.is_ascii() && !c.is_control()))
        .collect();
    if cleaned.chars().count() <= max {
        cleaned
    } else {
        cleaned.chars().take(max).collect()
    }
}

/// Truncate a message to [`MESSAGE_MAX_BYTES`] UTF-8 bytes, appending the
/// truncation suffix when trimming was required.
pub(crate) fn truncate_message(msg: &str) -> String {
    if msg.len() <= MESSAGE_MAX_BYTES {
        return msg.to_string();
    }
    let suffix = MESSAGE_TRUNCATION_SUFFIX;
    let keep = MESSAGE_MAX_BYTES.saturating_sub(suffix.len());
    // Walk back from `keep` to find a valid UTF-8 char boundary.
    let mut end = keep.min(msg.len());
    while end > 0 && !msg.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{}", &msg[..end], suffix)
}

/// Validate the API key format: `lgr_(sandbox|live)_[0-9a-f]{64}`.
fn validate_api_key(key: &str) -> Result<(), LogiraError> {
    let prefix_ok = key.starts_with("lgr_sandbox_") || key.starts_with("lgr_live_");
    let hex_part = key.splitn(3, '_').nth(2).unwrap_or("");
    let valid = prefix_ok
        && hex_part.len() == 64
        && hex_part.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));

    if valid {
        Ok(())
    } else {
        Err(LogiraError::InvalidApiKey(
            "key does not match lgr_(sandbox|live)_[0-9a-f]{64}".to_string(),
        ))
    }
}

/// Validate that the endpoint is a parseable http/https URL with a non-empty host.
fn validate_endpoint(endpoint: &str) -> Result<(), LogiraError> {
    let url = endpoint.parse::<reqwest::Url>().map_err(|e| {
        LogiraError::InvalidEndpoint(format!("cannot parse '{endpoint}': {e}"))
    })?;
    match url.scheme() {
        "http" | "https" => {}
        scheme => {
            return Err(LogiraError::InvalidEndpoint(format!(
                "unsupported scheme '{scheme}' — must be http or https"
            )));
        }
    }
    if url.host().is_none() {
        return Err(LogiraError::InvalidEndpoint(
            "endpoint URL has no host".to_string(),
        ));
    }
    Ok(())
}

/// Return `true` when the endpoint is plain HTTP pointing at a non-loopback host.
///
/// localhost / 127.0.0.0/8 (any 127.x.x.x) / ::1 are considered safe for local
/// development.
fn is_plaintext_http_endpoint(endpoint: &str) -> bool {
    let Ok(url) = endpoint.parse::<reqwest::Url>() else {
        return false;
    };
    if url.scheme() != "http" {
        return false;
    }
    let host = url.host_str().unwrap_or("");
    !is_loopback_host(host)
}

/// Return `true` for hosts that are loopback and safe to use over plain HTTP.
///
/// Named loopback: `localhost`.
/// IPv4 loopback: any address in 127.0.0.0/8 that actually parses as an IP.
/// IPv6 loopback: `::1`.
///
/// Hostnames that *start with* "127." but are not valid IPs (e.g. "127.example.com")
/// are NOT considered loopback — they would otherwise bypass HTTPS enforcement.
fn is_loopback_host(host: &str) -> bool {
    if host == "localhost" {
        return true;
    }
    // Parse as an IP address and use the standard library's authoritative check.
    // This correctly identifies 127.0.0.0/8 and ::1 without matching hostnames
    // that merely start with "127." (e.g. "127.example.com").
    host.parse::<std::net::IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

/// Parse a `Retry-After` response header into milliseconds.
///
/// Accepts an integer number of seconds.  HTTP-date format is not supported
/// here; callers should fall back to the default when this returns `None`.
fn parse_retry_after(resp: &reqwest::Response) -> Option<u64> {
    let header = resp.headers().get("retry-after")?;
    let val = header.to_str().ok()?;
    val.trim()
        .parse::<u64>()
        .ok()
        .and_then(|s| s.checked_mul(1_000).or(Some(RETRY_AFTER_CAP_MS)))
}

/// Current Unix epoch in milliseconds.
fn now_ms() -> u64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    // as_millis() returns u128; clamp to u64::MAX rather than truncating silently.
    u64::try_from(ms).unwrap_or(u64::MAX)
}

/// Default operational error reporter — writes to stderr.
fn default_on_error(msg: &str) {
    eprintln!("{msg}");
}

// ─── tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    // ── sanitize_str ──────────────────────────────────────────────────────────

    #[test]
    fn sanitize_strips_ascii_controls() {
        assert_eq!(sanitize_str("hello\x00world", 100), "helloworld");
        assert_eq!(sanitize_str("tab\there", 100), "tabhere");
        assert_eq!(sanitize_str("del\x7fok", 100), "delok");
        assert_eq!(sanitize_str("\x01\x02\x1f", 100), "");
    }

    #[test]
    fn sanitize_keeps_printable_ascii_and_space() {
        let s = "Hello, World! 123 @#$%";
        assert_eq!(sanitize_str(s, 100), s);
    }

    #[test]
    fn sanitize_keeps_non_ascii_non_control() {
        assert_eq!(sanitize_str("héllo wörld", 100), "héllo wörld");
        assert_eq!(sanitize_str("日本語", 100), "日本語");
    }

    #[test]
    fn sanitize_caps_at_max_chars() {
        let s = "a".repeat(300);
        let result = sanitize_str(&s, 50);
        assert_eq!(result.chars().count(), 50);
    }

    #[test]
    fn sanitize_max_is_char_count_not_bytes() {
        // "é" is 2 UTF-8 bytes; cap=3 chars → 6 bytes
        let result = sanitize_str("éééééé", 3);
        assert_eq!(result, "ééé");
    }

    #[test]
    fn sanitize_empty_input() {
        assert_eq!(sanitize_str("", 50), "");
    }

    // ── truncate_message ──────────────────────────────────────────────────────

    #[test]
    fn truncate_short_message_unchanged() {
        assert_eq!(truncate_message("hello"), "hello");
    }

    #[test]
    fn truncate_exactly_at_limit_unchanged() {
        let msg = "a".repeat(MESSAGE_MAX_BYTES);
        assert_eq!(truncate_message(&msg), msg);
    }

    #[test]
    fn truncate_over_limit_appends_suffix() {
        let msg = "a".repeat(MESSAGE_MAX_BYTES + 100);
        let result = truncate_message(&msg);
        assert!(result.ends_with(MESSAGE_TRUNCATION_SUFFIX));
        assert!(result.len() <= MESSAGE_MAX_BYTES);
    }

    #[test]
    fn truncate_respects_utf8_boundaries() {
        // "é" is 2 bytes; build a string that would split on a char boundary
        let base = "é".repeat(MESSAGE_MAX_BYTES / 2 + 10);
        let result = truncate_message(&base);
        assert!(result.len() <= MESSAGE_MAX_BYTES);
        // Must be valid UTF-8 (Rust string guarantee — this would panic otherwise)
        let _ = result.as_str();
    }

    // ── validate_api_key ──────────────────────────────────────────────────────

    #[test]
    fn api_key_valid_sandbox() {
        let key = format!("lgr_sandbox_{}", "a".repeat(64));
        assert!(validate_api_key(&key).is_ok());
    }

    #[test]
    fn api_key_valid_live() {
        let key = format!("lgr_live_{}", "0123456789abcdef".repeat(4));
        assert!(validate_api_key(&key).is_ok());
    }

    #[test]
    fn api_key_rejects_empty() {
        assert!(validate_api_key("").is_err());
    }

    #[test]
    fn api_key_rejects_wrong_prefix() {
        let key = format!("lgr_staging_{}", "a".repeat(64));
        assert!(validate_api_key(&key).is_err());
    }

    #[test]
    fn api_key_rejects_short_hex() {
        let key = format!("lgr_live_{}", "a".repeat(63));
        assert!(validate_api_key(&key).is_err());
    }

    #[test]
    fn api_key_rejects_long_hex() {
        let key = format!("lgr_live_{}", "a".repeat(65));
        assert!(validate_api_key(&key).is_err());
    }

    #[test]
    fn api_key_rejects_uppercase_hex() {
        let key = format!("lgr_live_{}", "A".repeat(64));
        assert!(validate_api_key(&key).is_err());
    }

    #[test]
    fn api_key_rejects_non_hex_chars() {
        let key = format!("lgr_live_{}", "g".repeat(64));
        assert!(validate_api_key(&key).is_err());
    }

    // ── validate_endpoint ─────────────────────────────────────────────────────

    #[test]
    fn endpoint_valid_https() {
        assert!(validate_endpoint("https://api.logirasdk.com").is_ok());
    }

    #[test]
    fn endpoint_valid_http_localhost() {
        assert!(validate_endpoint("http://localhost:3000").is_ok());
    }

    #[test]
    fn endpoint_rejects_ftp() {
        assert!(validate_endpoint("ftp://example.com").is_err());
    }

    #[test]
    fn endpoint_rejects_no_scheme() {
        assert!(validate_endpoint("api.logirasdk.com").is_err());
    }

    #[test]
    fn endpoint_rejects_no_host() {
        assert!(validate_endpoint("https://").is_err());
    }

    // ── is_loopback_host ──────────────────────────────────────────────────────

    #[test]
    fn loopback_matches_localhost() {
        assert!(is_loopback_host("localhost"));
    }

    #[test]
    fn loopback_matches_127_prefix() {
        assert!(is_loopback_host("127.0.0.1"));
        assert!(is_loopback_host("127.255.255.255"));
    }

    #[test]
    fn loopback_matches_ipv6() {
        assert!(is_loopback_host("::1"));
    }

    #[test]
    fn loopback_rejects_public_host() {
        assert!(!is_loopback_host("api.logirasdk.com"));
        assert!(!is_loopback_host("128.0.0.1"));
        assert!(!is_loopback_host("localhostx"));
    }

    #[test]
    fn loopback_rejects_hostname_starting_with_127() {
        // "127.example.com" starts with "127." but is not an IP — must NOT be
        // treated as loopback, otherwise HTTPS enforcement would be bypassed.
        assert!(!is_loopback_host("127.example.com"));
        assert!(!is_loopback_host("127.evil.internal"));
    }

    #[test]
    fn loopback_matches_full_127_range() {
        // Any valid IP in 127.0.0.0/8 is loopback.
        assert!(is_loopback_host("127.0.0.1"));
        assert!(is_loopback_host("127.0.0.0"));
        assert!(is_loopback_host("127.255.255.255"));
    }

    // ── now_ms ────────────────────────────────────────────────────────────────

    #[test]
    fn now_ms_increases() {
        let t1 = now_ms();
        let t2 = now_ms();
        assert!(t2 >= t1);
    }

    #[test]
    fn now_ms_nonzero() {
        assert!(now_ms() > 0);
    }

    // ── Unicode edge cases (comment correctness) ──────────────────────────────

    #[test]
    fn sanitize_strips_c1_controls() {
        // U+0085 NEL is in the C1/Cc range — is_control() returns true → stripped
        assert_eq!(sanitize_str("\u{0085}", 100), "");
        // U+0080 through U+009F are all Cc
        assert_eq!(sanitize_str("\u{0080}\u{009F}", 100), "");
    }

    #[test]
    fn sanitize_keeps_zwsp_and_line_separator() {
        // U+200B (ZWSP, Cf) and U+2028 (Zl) are NOT stripped — Rust's
        // is_control() only covers the Cc category.  This test documents the
        // actual behaviour so callers are not surprised.
        let zwsp = "\u{200B}";
        let ls = "\u{2028}";
        assert_eq!(sanitize_str(zwsp, 100), zwsp);
        assert_eq!(sanitize_str(ls, 100), ls);
    }

    // ── trace_id empty-string normalisation ───────────────────────────────────

    #[test]
    fn sanitize_all_control_chars_is_empty() {
        // All control characters → sanitize returns "" → build_entry maps to None
        assert_eq!(sanitize_str("\x00\x01\x7f", 100), "");
    }

    #[test]
    fn sanitize_mixed_keeps_printable_part() {
        // Control chars stripped, printable chars kept
        assert_eq!(sanitize_str("ok\x00ok", 100), "okok");
    }

    // ── level fallback ────────────────────────────────────────────────────────

    #[test]
    fn sanitize_level_all_controls_is_empty() {
        // Ensure the prerequisite: all-control input produces empty string.
        assert_eq!(sanitize_str("\x00\x1f\x7f", LEVEL_MAX_CHARS), "");
    }

    #[test]
    fn level_all_controls_produces_empty_sanitize_result() {
        // This documents the contract: sanitize_str("\x00", 50) == "".
        // build_entry then maps "" → "custom".  Tested indirectly here via
        // sanitize_str because build_entry requires a full LoggerInner.
        let s = sanitize_str("\x00", LEVEL_MAX_CHARS);
        let level = if s.is_empty() { "custom".to_string() } else { s };
        assert_eq!(level, "custom");
    }
}
