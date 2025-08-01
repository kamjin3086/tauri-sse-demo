# Tauri 2 + React + TypeScript SSE Demo

A minimal desktop application showcasing:

* Tauri 2 (Rust backend)
* React + Vite frontend
* Server-Sent Events (SSE) client & **local** Node SSE demo server

## Prerequisites

* **Rust** toolchain (stable) + `cargo`
* **Node.js ≥ 18** (includes `npm` / `pnpm`)
* **pnpm** (recommended) – `npm i -g pnpm`
* On Windows: build tools for Rust (`llvm` / `msvc`) and enabled Developer Mode

## Getting Started

```bash
# install JS deps
pnpm install

# run the app in development mode (frontend + tauri)
pnpm tauri dev
```

Inside the window you can:

1. **Start Local SSE Server** – launches a tiny Node HTTP server (see `sse-server.cjs`).
2. **Start Connection** – connects to `http://localhost:4000/events` and streams messages every second.
3. Stop buttons toggle accordingly.

## Production Build

```bash
# bundles the frontend and builds the native binaries
pnpm tauri build
```
Artifacts are output to `src-tauri/target/{platform}/release` and the `/dist` folder.

## License

MIT © 2025-present
