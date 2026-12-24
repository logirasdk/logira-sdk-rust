use serde::Serialize;
use serde_json::Value;
use std::time::Duration;

/// Configuration for the Logira logger.
#[derive(Clone)]
pub struct LoggerConfig {
    /// Your Logira API key (required). Must match `lgr_(sandbox|live)_[0-9a-f]{64}`.
    pub api_key: String,

    /// Service name tag applied to every log entry (optional).
    pub service: Option<String>,

    /// Number of entries to accumulate before flushing (default: 20, clamped 1–100).
    pub batch_size: usize,

    /// How often the background task flushes the queue (default: 5s, min 100ms).
    pub flush_interval: Duration,

    /// Logira ingest endpoint (default: `https://api.logirasdk.com`).
    pub endpoint: String,

    /// Maximum number of entries the queue can hold before oldest are dropped
    /// (default: max(batch_size * 5, 100)).
    pub max_queue_size: Option<usize>,

    /// Callback invoked when an operational error occurs (e.g. network failure, queue
    /// overflow). The default implementation writes to `stderr` via `eprintln!`.
    pub on_error: Option<fn(&str)>,
}

impl std::fmt::Debug for LoggerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoggerConfig")
            .field("api_key", &"[redacted]")
            .field("service", &self.service)
            .field("batch_size", &self.batch_size)
            .field("flush_interval", &self.flush_interval)
            .field("endpoint", &self.endpoint)
            .field("max_queue_size", &self.max_queue_size)
            .field("on_error", &self.on_error.map(|_| "<fn>"))
            .finish()
    }
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            service: None,
            batch_size: 20,
            flush_interval: Duration::from_secs(5),
            endpoint: "https://api.logirasdk.com".to_string(),
            max_queue_size: None,
            on_error: None,
        }
    }
}

/// A single buffered log entry waiting to be flushed.
#[derive(Debug, Clone, Serialize)]
pub struct LogEntry {
    pub level: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
}

/// The JSON body sent to `POST /v1/logs/batch`.
#[derive(Debug, Serialize)]
pub(crate) struct BatchPayload<'a> {
    pub logs: &'a [LogEntry],
}

/// Errors returned by logger construction.
#[derive(Debug)]
pub enum LogiraError {
    /// The provided API key did not match the required format.
    InvalidApiKey(String),
    /// The provided endpoint URL is not a valid http/https URL.
    InvalidEndpoint(String),
}

impl std::fmt::Display for LogiraError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogiraError::InvalidApiKey(msg) => write!(f, "Invalid API key: {msg}"),
            LogiraError::InvalidEndpoint(msg) => write!(f, "Invalid endpoint: {msg}"),
        }
    }
}

impl std::error::Error for LogiraError {}
