import { useState, useEffect, useCallback } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { listen, Event } from '@tauri-apps/api/event';
import './App.css'; // 引入样式文件

// 为从后端接收的数据定义一个类型，增强代码健壮性
interface SseData {
  id: number;
  message: string;
}

function App() {
  // 使用 useState 管理所有动态数据
  const [isConnected, setIsConnected] = useState(false);
  const [status, setStatus] = useState('Idle');
  const [messages, setMessages] = useState<SseData[]>([]);
  const [serverRunning, setServerRunning] = useState(false);

  // 使用 useCallback 优化事件处理函数，防止不必要的重渲染
  const handleStartServer = useCallback(async () => {
    console.log('Attempting to start local SSE server...');
    try {
      await invoke("start_local_sse_server");
      setServerRunning(true);
      console.log('Local SSE server started');
      alert("Local SSE server started (http://localhost:4000)");
    } catch (e) {
      console.error('Start server failed', e);
      alert(`Start Failed: ${e}`);
    }
  }, []);

  const handleStopServer = useCallback(async () => {
    console.log('Attempting to stop local SSE server...');
    try {
      await invoke("stop_local_sse_server");
      setServerRunning(false);
      console.log('Local SSE server stopped');
      alert("Local SSE server stopped");
    } catch (e) {
      console.error('Stop server failed', e);
      alert(`Stop Failed: ${e}`);
    }
  }, []);

  const handleStart = useCallback(async () => {
    console.log('Start connection clicked');
    // 在开始新连接前，先重置状态
    setMessages([]);
    try {
      const SSE_URL = "http://localhost:4000/events";
      await invoke("start_sse", { url: SSE_URL });
      setIsConnected(true); // 调用成功后，更新连接状态
      console.log('SSE connection started');
    } catch (e) {
      setStatus(`Failed to start: ${e}`);
      console.error('Start connection failed', e);
    }
  }, []);

  const handleStop = useCallback(async () => {
    console.log('Stop connection clicked');
    try {
      await invoke("stop_sse");
      console.log('Stop signal sent to backend');
      // 后端会发出 sse-status 事件来确认关闭，所以这里暂时不设置状态
    } catch (e) {
      setStatus(`Failed to stop: ${e}`);
      console.error('Stop connection failed', e);
    }
  }, []);

  // 使用 useEffect 来处理副作用，如设置和清理事件监听器
  useEffect(() => {
    console.log('App mounted, setting up event listeners');
    // 定义一个数组来存储所有 unlisten 函数，以便后续统一清理
    const unlistenFunctions: (() => void)[] = [];

    // 异步函数用于设置所有监听器
    const setupListeners = async () => {
      try {
        const unlistenEvent = await listen<string>("sse-event", (event: Event<string>) => {
          // 我们期望数据是 JSON 字符串，所以解析它
          const data: SseData = JSON.parse(event.payload);
          // 使用函数式更新，以获取最新的 state
          setMessages(prevMessages => [data, ...prevMessages]);
        });

        const unlistenStatus = await listen<string>("sse-status", (event: Event<string>) => {
          setStatus(event.payload);
          // 如果状态消息表示连接已关闭，更新连接状态
          if (event.payload.includes("closed") || event.payload.includes("failed")) {
            setIsConnected(false);
          }
        });

        const unlistenError = await listen<string>("sse-error", (event: Event<string>) => {
          setStatus(`Error: ${event.payload}`);
          setIsConnected(false);
        });

        unlistenFunctions.push(unlistenEvent, unlistenStatus, unlistenError);
      } catch (e) {
        console.error("Failed to set up listeners:", e);
        setStatus("Failed to initialize listeners.");
      }
    };
    
    setupListeners();

    // 查询服务器状态
    invoke<boolean>("local_sse_server_status").then(setServerRunning).catch(console.error);

    // useEffect 的清理函数：在组件卸载时执行
    return () => {
      console.log("Cleaning up listeners...");
      // 调用 stop 命令确保后端任务也被终止
      invoke("stop_sse").catch(console.error);
      // 执行所有 unlisten 函数
      unlistenFunctions.forEach(unlisten => unlisten());
    };
  }, []); // 空依赖数组意味着这个 effect 只在组件挂载时运行一次

  useEffect(() => {
    console.log('Server running state changed:', serverRunning);
  }, [serverRunning]);

  useEffect(() => {
    console.log('Connection state changed:', isConnected);
  }, [isConnected]);

  return (
    <div className="container">
      <div className="controls">
        <button onClick={serverRunning ? handleStopServer : handleStartServer}>
          {serverRunning ? 'Stop Local SSE Server' : 'Start Local SSE Server'}
        </button>
        <button onClick={isConnected ? handleStop : handleStart} disabled={!serverRunning && !isConnected}>
          {isConnected ? 'Stop Connection' : 'Start Connection'}
        </button>
      </div>
      <hr className="divider" />
      <div className="status-box">
        <div className="status-line">
          <span className={`indicator ${serverRunning ? 'green' : 'red'}`}></span>
          <strong>Server:</strong> {serverRunning ? 'Running' : 'Stopped'}
        </div>
        <div className="status-line">
          <span className={`indicator ${isConnected ? 'green' : serverRunning ? 'yellow' : 'red'}`}></span>
          <strong>SSE:</strong> {status}
        </div>
      </div>
      <hr className="divider" />
      <div className="messages">
        <h2>Received Messages:</h2>
        <ul id="message-list">
          {messages.length === 0 && <li>Waiting for data...</li>}
          {messages.map((msg) => (
            // 使用唯一 ID 作为 key，这是 React 列表渲染的最佳实践
            <li key={msg.id}>
              <strong>ID:</strong> {msg.id}, <strong>Message:</strong> {msg.message}
            </li>
          ))}
        </ul>
      </div>
    </div>
  );
}

export default App;