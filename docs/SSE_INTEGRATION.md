# Integrating Server-Sent Events (SSE) in a Tauri Project

This document extracts the complete SSE implementation from this repository (Tauri 2 + React with Vite) and shows the minimal steps required to reuse it in any other Tauri application.

---

## Table of Contents

1. Dependencies
2. Rust Backend
   - Shared State & Globals
   - `start_sse` / `stop_sse` commands
3. Front-End Usage (React Example)
4. Optional: Local Node.js SSE Server for Testing
5. Sequence Diagram

---

## 1. Dependencies

### 1.1 `Cargo.toml`
```toml
[dependencies]
tauri = { version = "2", features = ["devtools"] }
# Optional – open external URLs
tauri-plugin-opener = "2"
# HTTP client for SSE
reqwest = { version = "0.12", features = ["stream"] }
# Async runtime
tokio = { version = "1", features = ["full"] }
# Byte-stream utilities
futures-util = "0.3"
# Thread-safe singletons
lazy_static = "1"
```

### 1.2 Front-End
```bash
pnpm add @tauri-apps/api
```

---

## 2. Rust Backend Implementation

### 2.1 Shared State & Globals
```rust
use futures_util::StreamExt;
use reqwest::{Client, Method};
use std::sync::Mutex;
use tokio::sync::broadcast;
use tauri::{AppHandle, State};
use serde_json::Value;
use std::collections::HashMap;
use lazy_static::lazy_static;

// (Optional) keep a child-process handle for a local test server
lazy_static! {
    pub static ref SERVER_CHILD: std::sync::Mutex<Option<std::process::Child>> = std::sync::Mutex::new(None);
}

// Shared across `start_sse` / `stop_sse` so we can gracefully close the stream
pub struct AppState {
    pub sse_shutdown_sender: Mutex<Option<broadcast::Sender<()>>>,
}

impl AppState {
    pub fn new() -> Self {
        Self { sse_shutdown_sender: Mutex::new(None) }
    }
}
```

### 2.2 `start_sse` Command
```rust
/// Start an SSE connection with optional HTTP method / headers / JSON body.
#[tauri::command]
pub async fn start_sse(
    app: AppHandle,
    state: State<'_, AppState>,
    url: String,
    method: Option<String>,             // e.g. "POST"
    headers: Option<HashMap<String,String>>, // {"Authorization": "Bearer xxx"}
    body: Option<Value>,               // any JSON value accepted by reqwest
) -> Result<(), String> {
    // disconnect existing stream if present
    if let Some(tx) = state.sse_shutdown_sender.lock().unwrap().take() { let _ = tx.send(()); }

    // create new shutdown channel
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
    *state.sse_shutdown_sender.lock().unwrap() = Some(shutdown_tx);

    let client = Client::new();

    tauri::async_runtime::spawn(async move {
        app.emit("sse-status", "Connecting...").ok();

        // Build request dynamically
        let mut req = match method.unwrap_or_else(|| "GET".to_string()).to_uppercase().as_str() {
            "POST" => client.post(&url),
            "PUT"  => client.request(Method::PUT,&url),
            _       => client.get(&url),
        };
        req = req.header("Accept","text/event-stream");
        if let Some(h) = &headers { for (k,v) in h { req = req.header(k,v); } }
        if let Some(b) = &body    { req = req.json(b); }

        let res = match req.send().await {
            Ok(r) => r,
            Err(e) => { app.emit("sse-error", e.to_string()).ok(); return; }
        };
        if !res.status().is_success() {
            app.emit("sse-error", format!("Request failed: {}", res.status())).ok();
            return;
        }
        app.emit("sse-status","Connected. Listening for events...").ok();

        let mut stream = res.bytes_stream();
        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => { app.emit("sse-status","Connection closed by user.").ok(); break; },
                Some(item) = stream.next() => {
                    match item {
                        Ok(bytes) => {
                            let chunk = String::from_utf8_lossy(&bytes);
                            for line in chunk.lines() {
                                let payload = line.strip_prefix("data:").unwrap_or(line).trim();
                                if !payload.is_empty() { app.emit("sse-event", payload.to_string()).ok(); }
                            }
                        },
                        Err(e) => { app.emit("sse-error", e.to_string()).ok(); break; }
                    }
                },
                else => break,
            }
        }
        app.emit("sse-status","Connection closed.").ok();
    });

    Ok(())
}
```

### 2.3 `stop_sse` Command
```rust
#[tauri::command]
async fn stop_sse(state: State<'_, AppState>) -> Result<(), String> {
    if let Some(sender) = state.sse_shutdown_sender.lock().unwrap().take() {
        sender.send(()).map_err(|e| e.to_string())?;
        Ok(())
    } else {
        Err("No active SSE connection to stop.".into())
    }
}
```

### 2.4 Registering Commands
```rust
pub fn run() {
    tauri::Builder::default()
        .manage(sse::AppState::new())
        .invoke_handler(tauri::generate_handler![sse::start_sse, sse::stop_sse /* other cmds */])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
```

---

## 3. Front-End Usage (React)

The following component shows how to start/stop SSE and listen for events coming from the Rust backend.

```tsx
import { useState, useEffect, useCallback } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { listen, Event } from '@tauri-apps/api/event';

interface SseData { id: number; message: string; }

export default function SseDemo() {
  const [status, setStatus] = useState('Idle');
  const [messages, setMessages] = useState<SseData[]>([]);
  const [connected, setConnected] = useState(false);

  const start = useCallback(async () => {
    const url = 'http://localhost:4000/events'; // your SSE endpoint
    await invoke('start_sse', {
      url,
      method: 'POST', // optional, default GET
      headers: { Authorization: 'Bearer token' },
      body: { stream: true } // optional JSON body
    });
    setConnected(true);
  }, []);

  const stop = useCallback(async () => {
    await invoke('stop_sse');
  }, []);

  useEffect(() => {
    const unlisten: (() => void)[] = [];
    (async () => {
      unlisten.push(await listen<string>('sse-event', (e: Event<string>) => {
        setMessages(prev => [JSON.parse(e.payload), ...prev]);
      }));
      unlisten.push(await listen<string>('sse-status', (e) => {
        setStatus(e.payload);
        if (e.payload.includes('closed')) setConnected(false);
      }));
      unlisten.push(await listen<string>('sse-error', (e) => {
        setStatus('Error: ' + e.payload);
        setConnected(false);
      }));
    })();
    return () => { unlisten.forEach(u => u()); invoke('stop_sse').catch(() => {}); };
  }, []);

  return (
    <div>
      <button onClick={connected ? stop : start}>
        {connected ? 'Stop' : 'Start'} SSE
      </button>
      <p>Status: {status}</p>
      <ul>
        {messages.map(m => (
          <li key={m.id}>{m.id} — {m.message}</li>
        ))}
      </ul>
    </div>
  );
}
```

---

## 4. Local Node.js SSE Server (Optional)
If your real backend is not ready, spin up a tiny Node script for quick testing:

```js
const http = require('http');
const PORT = 4000;
http.createServer((req, res) => {
  if (req.url === '/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*',
    });
    const send = () => res.write(`data: ${JSON.stringify({ ts: Date.now() })}\n\n`);
    send();
    const id = setInterval(send, 1000);
    req.on('close', () => clearInterval(id));
  } else { res.writeHead(404); res.end(); }
}).listen(PORT, () => console.log(`SSE server at http://localhost:${PORT}/events`));
```

---

## 5. Sequence Diagram
```mermaid
sequenceDiagram
  participant React
  participant Tauri_Rust
  participant SSE_Server

  React->>Tauri_Rust: invoke("start_sse", url)
  Tauri_Rust->>SSE_Server: HTTP GET (Accept: text/event-stream)
  SSE_Server-->>Tauri_Rust: event-stream data
  loop every message
    Tauri_Rust->>React: emit("sse-event", data)
  end
  React->>Tauri_Rust: invoke("stop_sse")
  Tauri_Rust->>Tauri_Rust: shutdown via broadcast
  Tauri_Rust->>React: emit("sse-status", "Connection closed by user.")
```

You now have everything you need to integrate SSE into your own Tauri application 🎉 