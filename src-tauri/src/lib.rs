// Learn more about Tauri commands at https://tauri.app/develop/calling-rust/
#[tauri::command]
fn greet(name: &str) -> String {
    format!("Hello, {}! You've been greeted from Rust!", name)
}

use futures_util::StreamExt;
use reqwest::Client;
use std::sync::Mutex;
use tauri::{AppHandle, State, Emitter};
use tokio::sync::broadcast;
use std::{process::Stdio, sync::Mutex as StdMutex};
use lazy_static::lazy_static;

// 全局保存子进程句柄，方便后续终止
lazy_static! {
    static ref SERVER_CHILD: StdMutex<Option<std::process::Child>> = StdMutex::new(None);
}

#[tauri::command]
fn start_local_sse_server() -> Result<(), String> {
    let mut guard = SERVER_CHILD.lock().unwrap();
    if guard.is_some() {
        println!("SSE server already running.");
        return Ok(()); // 已经启动
    }

    let child = std::process::Command::new("node")
        .arg("../sse-server.cjs")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| e.to_string())?;

    *guard = Some(child);
    println!("Local SSE server started on port 4000");
    Ok(())
}

#[tauri::command]
fn stop_local_sse_server() -> Result<(), String> {
    let mut guard = SERVER_CHILD.lock().unwrap();
    if let Some(mut child) = guard.take() {
        child.kill().map_err(|e| e.to_string())?;
        println!("Local SSE server stopped.");
    }
    Ok(())
}

#[tauri::command]
fn local_sse_server_status() -> bool {
    SERVER_CHILD.lock().unwrap().is_some()
}

// 使用 Tauri 的 State 来管理我们的停止信号发送器
// 这样我们就可以在不同的命令之间共享它
struct AppState {
    sse_shutdown_sender: Mutex<Option<broadcast::Sender<()>>>,
}

impl AppState {
    fn new() -> Self {
        Self {
            sse_shutdown_sender: Mutex::new(None),
        }
    }
}

// 启动 SSE 连接的命令
#[tauri::command]
async fn start_sse(
    app: AppHandle,
    state: State<'_, AppState>,
    url: String,
) -> Result<(), String> {
    // 创建一个广播通道用于发送停止信号
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel(1);

    // 将发送器存储在共享状态中，以便 stop_sse 命令可以访问它
    *state.sse_shutdown_sender.lock().unwrap() = Some(shutdown_tx);

    let client = Client::new();

    // 使用 tokio::spawn 运行一个独立的异步任务，避免阻塞 UI
    tokio::spawn(async move {
        app.emit("sse-status", "Connecting...").ok();
        let res = match client.get(&url).header("Accept", "text/event-stream").send().await {
            Ok(res) => res,
            Err(e) => {
                app.emit("sse-error", e.to_string()).ok();
                return;
            }
        };

        if !res.status().is_success() {
            app.emit("sse-error", format!("Request failed with status: {}", res.status())).ok();
            return;
        }

        app.emit("sse-status", "Connected. Listening for events...").ok();
        let mut stream = res.bytes_stream();

        // 使用 tokio::select! 同时监听数据流和停止信号
        loop {
            tokio::select! {
                // 分支1: 接收到停止信号，退出循环
                _ = shutdown_rx.recv() => {
                    println!("SSE connection is being shut down by command.");
                    app.emit("sse-status", "Connection closed by user.").ok();
                    break;
                }
                // 分支2: 从流中获取下一个数据块
                Some(item) = stream.next() => {
                    match item {
                        Ok(bytes) => {
                            let chunk = String::from_utf8_lossy(&bytes);
                            // SSE 消息以 "data:" 开头，我们需要逐行解析
                            for line in chunk.lines() {
                                if let Some(data) = line.strip_prefix("data:") {
                                    let trimmed_data = data.trim();
                                    if !trimmed_data.is_empty() {
                                        // 成功解析，发送 sse-event 事件到前端
                                        app.emit("sse-event", trimmed_data.to_string()).ok();
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            app.emit("sse-error", e.to_string()).ok();
                            break;
                        }
                    }
                }
                // 流结束，也退出循环
                else => break,
            }
        }
        println!("SSE stream finished.");
    });

    Ok(())
}

// 停止 SSE 连接的命令
#[tauri::command]
async fn stop_sse(state: State<'_, AppState>) -> Result<(), String> {
    // 从共享状态中获取发送器，并发送停止信号
    if let Some(sender) = state.sse_shutdown_sender.lock().unwrap().take() {
        // 发送一个信号，让 tokio::select! 捕获到并退出循环
        sender.send(()).map_err(|e| e.to_string())?;
        println!("Stop signal sent.");
        Ok(())
    } else {
        Err("No active SSE connection to stop.".into())
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
    .manage(AppState::new()) 
        .plugin(tauri_plugin_opener::init())
        .invoke_handler(tauri::generate_handler![greet,start_sse, stop_sse, start_local_sse_server, stop_local_sse_server, local_sse_server_status])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
