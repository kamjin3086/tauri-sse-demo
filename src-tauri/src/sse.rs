use futures_util::StreamExt;
use reqwest::{Client, Method};
use std::sync::Mutex;
use tokio::sync::broadcast;
use tauri::{AppHandle, State};
use serde_json::Value;
use std::collections::HashMap;
use lazy_static::lazy_static;

lazy_static! {
    /// Optional: keep a child process handle if you need to launch a local test server
    pub static ref SERVER_CHILD: std::sync::Mutex<Option<std::process::Child>> = std::sync::Mutex::new(None);
}

/// Global state shared between `start_sse` and `stop_sse` to gracefully shut down the stream.
pub struct AppState {
    pub sse_shutdown_sender: Mutex<Option<broadcast::Sender<()>>>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            sse_shutdown_sender: Mutex::new(None),
        }
    }
}

/// Start an SSE connection.
///
/// * `url`     – Full SSE endpoint
/// * `method`  – Optional: GET / POST / ... (default GET)
/// * `headers` – Optional: extra headers
/// * `body`    – Optional: JSON body (useful for POST)
#[tauri::command]
pub async fn start_sse(
    app: AppHandle,
    state: State<'_, AppState>,
    url: String,
    method: Option<String>,
    headers: Option<HashMap<String, String>>,
    body: Option<Value>,
) -> Result<(), String> {
    // disconnect any existing stream first
    if let Some(sender) = state.sse_shutdown_sender.lock().unwrap().take() {
        let _ = sender.send(());
    }

    // new broadcast channel to shut down
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
    *state.sse_shutdown_sender.lock().unwrap() = Some(shutdown_tx);

    let client = Client::new();

    // spawn in background so UI thread is non-blocking
    tauri::async_runtime::spawn(async move {
        app.emit("sse-status", "Connecting...").ok();

        // --- build request ---
        let http_method = method.unwrap_or_else(|| "GET".to_string()).to_uppercase();
        let mut req_builder = match http_method.as_str() {
            "POST" => client.post(&url),
            "PUT" => client.request(Method::PUT, &url),
            _ => client.get(&url),
        };

        // enforce SSE accept header
        req_builder = req_builder.header("Accept", "text/event-stream");

        // additional headers
        if let Some(hdrs) = &headers {
            for (k, v) in hdrs {
                req_builder = req_builder.header(k, v);
            }
        }

        // attach body for POST/PUT
        if matches!(http_method.as_str(), "POST" | "PUT") {
            if let Some(b) = &body {
                req_builder = req_builder.json(b);
            }
        }

        // send request
        let res = match req_builder.send().await {
            Ok(r) => r,
            Err(e) => {
                app.emit("sse-error", e.to_string()).ok();
                return;
            }
        };

        if !res.status().is_success() {
            app.emit("sse-error", format!("Request failed: {}", res.status())).ok();
            return;
        }
        app.emit("sse-status", "Connected. Listening for events...").ok();

        let mut stream = res.bytes_stream();
        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    app.emit("sse-status", "Connection closed by user.").ok();
                    break;
                },
                Some(item) = stream.next() => {
                    match item {
                        Ok(bytes) => {
                            let chunk = String::from_utf8_lossy(&bytes);
                            for line in chunk.lines() {
                                let payload = if let Some(data) = line.strip_prefix("data:") {
                                    data.trim()
                                } else {
                                    // Some servers (e.g., Ollama) send raw JSON lines
                                    line.trim()
                                };
                                if !payload.is_empty() {
                                    app.emit("sse-event", payload.to_string()).ok();
                                }
                            }
                        },
                        Err(e) => {
                            app.emit("sse-error", e.to_string()).ok();
                            break;
                        }
                    }
                },
                else => break,
            }
        }

        // normal termination
        app.emit("sse-status", "Connection closed.").ok();
    });

    Ok(())
}

/// Stop the active SSE connection.
#[tauri::command]
pub async fn stop_sse(state: State<'_, AppState>) -> Result<(), String> {
    if let Some(sender) = state.sse_shutdown_sender.lock().unwrap().take() {
        sender.send(()).map_err(|e| e.to_string())?;
        Ok(())
    } else {
        Err("No active SSE connection to stop.".into())
    }
} 