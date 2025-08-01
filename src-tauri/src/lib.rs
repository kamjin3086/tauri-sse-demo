// Learn more about Tauri commands at https://tauri.app/develop/calling-rust/
#[tauri::command]
fn greet(name: &str) -> String {
    format!("Hello, {}! You've been greeted from Rust!", name)
}

use std::process::Stdio;
mod sse;

// (SERVER_CHILD accessed via sse::SERVER_CHILD)

#[tauri::command]
fn start_local_sse_server() -> Result<(), String> {
    let mut guard = sse::SERVER_CHILD.lock().unwrap();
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
    let mut guard = sse::SERVER_CHILD.lock().unwrap();
    if let Some(mut child) = guard.take() {
        child.kill().map_err(|e| e.to_string())?;
        println!("Local SSE server stopped.");
    }
    Ok(())
}

#[tauri::command]
fn local_sse_server_status() -> bool {
    sse::SERVER_CHILD.lock().unwrap().is_some()
}

// AppState 已移动至 sse 模块

// start_sse 与 stop_sse 由 sse 模块提供

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
    .manage(sse::AppState::new()) 
        .plugin(tauri_plugin_opener::init())
        .invoke_handler(tauri::generate_handler![greet, sse::start_sse, sse::stop_sse, start_local_sse_server, stop_local_sse_server, local_sse_server_status])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
