/// Sends 80 test log entries to the Logira API to verify the SDK end-to-end.
///
/// Usage:
///   LOGIRA_API_KEY=lgr_sandbox_<key> cargo run --example consume_test
///   LOGIRA_API_KEY=lgr_sandbox_<key> LOGIRA_ENDPOINT=http://localhost:3000 cargo run --example consume_test
use logira_sdk::{Logger, LoggerConfig};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let api_key = std::env::var("LOGIRA_API_KEY").unwrap_or_else(|_| {
        eprintln!("LOGIRA_API_KEY environment variable is required");
        std::process::exit(1);
    });

    let endpoint = std::env::var("LOGIRA_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:3000".to_string());

    println!("logira consume-test: endpoint={endpoint}");

    let logger = Logger::new(LoggerConfig {
        api_key,
        service: Some("consume-test".to_string()),
        batch_size: 20,
        flush_interval: Duration::from_secs(5),
        endpoint,
        ..Default::default()
    })
    .unwrap_or_else(|e| {
        eprintln!("Failed to create logger: {e}");
        std::process::exit(1);
    });

    for i in 0..80 {
        let level_index = i % 4;
        let trace_id = if i % 5 == 0 {
            Some(format!("trace-{:04}", i))
        } else {
            None
        };
        let metadata = if i % 3 == 0 {
            Some(json!({
                "index": i,
                "batch": i / 20,
                "component": "consume-test"
            }))
        } else {
            None
        };

        let trace_ref: Option<&str> = trace_id.as_deref();

        match level_index {
            0 => {
                logger
                    .info(
                        &format!("Test info log entry #{i}"),
                        metadata,
                        trace_ref,
                    )
                    .await;
            }
            1 => {
                logger
                    .warn(
                        &format!("Test warn log entry #{i} — something looks off"),
                        metadata,
                        trace_ref,
                    )
                    .await;
            }
            2 => {
                logger
                    .error(
                        &format!("Test error log entry #{i} — simulated failure"),
                        metadata,
                        trace_ref,
                    )
                    .await;
            }
            _ => {
                logger
                    .debug(
                        &format!("Test debug log entry #{i} — verbose details"),
                        metadata,
                        trace_ref,
                    )
                    .await;
            }
        }

        // Also emit a custom-level entry every 10 logs.
        if i % 10 == 0 {
            logger
                .custom(
                    "trace",
                    &format!("Custom trace entry at index {i}"),
                    Some(json!({ "i": i })),
                    None,
                )
                .await;
        }
    }

    println!("logira consume-test: all 80 entries enqueued, flushing…");
    logger.shutdown().await;
    println!("logira consume-test: done");
}
