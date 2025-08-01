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
use reqwest::Client;
use std::sync::Mutex;
use tauri::{AppHandle, State};
use tokio::sync::broadcast;
use lazy_static::lazy_static;

// (Optional) keep a child-process handle for a local test server
lazy_static! {
    static ref SERVER_CHILD: std::sync::Mutex<Option<std::process::Child>> = std::sync::Mutex::new(None);
}

// Share the shutdown sender between commands
struct AppState {
    sse_shutdown_sender: Mutex<Option<broadcast::Sender<()>>>,
}

impl AppState {
    fn new() -> Self {
        Self { sse_shutdown_sender: Mutex::new(None) }
    }
}
```

### 2.2 `start_sse` Command
```rust
#[tauri::command]
async fn start_sse(app: AppHandle, state: State<'_, AppState>, url: String) -> Result<(), String> {
    // Broadcast channel to allow clean shutdown
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
    *state.sse_shutdown_sender.lock().unwrap() = Some(shutdown_tx);

    let client = Client::new();

    // Run in background to avoid blocking the UI thread
    tokio::spawn(async move {
        app.emit("sse-status", "Connecting...").ok();
        let res = match client.get(&url).header("Accept", "text/event-stream").send().await {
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
                                if let Some(data) = line.strip_prefix("data:") {
                                    let data = data.trim();
                                    if !data.is_empty() {
                                        app.emit("sse-event", data.to_string()).ok();
                                    }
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
        .manage(AppState::new())
        .invoke_handler(tauri::generate_handler![start_sse, stop_sse /* more commands */])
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
    await invoke('start_sse', { url });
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