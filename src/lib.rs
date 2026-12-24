//! # logira-sdk
//!
//! Official Rust SDK for the [Logira](https://logirasdk.com) structured logging
//! platform.
//!
//! ## Quick start
//!
//! ```rust,no_run
//! use logira_sdk::{Logger, LoggerConfig};
//! use serde_json::json;
//! use std::time::Duration;
//!
//! #[tokio::main]
//! async fn main() {
//!     let logger = Logger::new(LoggerConfig {
//!         api_key: "lgr_live_<your-64-hex-key>".to_string(),
//!         service: Some("my-service".to_string()),
//!         batch_size: 20,
//!         flush_interval: Duration::from_secs(5),
//!         ..Default::default()
//!     })
//!     .expect("failed to create logger");
//!
//!     logger.info("Server started", None, None).await;
//!
//!     logger
//!         .error(
//!             "Database connection failed",
//!             Some(json!({ "db": "postgres", "retries": 3 })),
//!             Some("trace-abc-123"),
//!         )
//!         .await;
//!
//!     logger.shutdown().await;
//! }
//! ```
//!
//! ## Configuration
//!
//! All options are set via [`LoggerConfig`]:
//!
//! | Field | Default | Description |
//! |---|---|---|
//! | `api_key` | *(required)* | Your Logira API key |
//! | `service` | `None` | Service name tag |
//! | `batch_size` | `20` | Entries per flush (1–100) |
//! | `flush_interval` | `5s` | Background flush interval (min 100ms) |
//! | `endpoint` | `https://api.logirasdk.com` | Ingest endpoint |
//! | `max_queue_size` | `max(batch_size*5, 100)` | Queue capacity before drops |
//! | `on_error` | `eprintln!` | Error callback |
//!
//! ## Environment variables
//!
//! | Variable | Effect |
//! |---|---|
//! | `RUST_ENV` | Attached as `environment` on every log entry |
//! | `APP_ENV` | Fallback when `RUST_ENV` is not set |

mod logger;
mod types;

pub use logger::Logger;
pub use types::{LogEntry, LoggerConfig, LogiraError};
