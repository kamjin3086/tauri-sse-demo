// Simple SSE server in CommonJS (works even when "type":"module")
const http = require('http');

const PORT = 4000;

const server = http.createServer((req, res) => {
  if (req.url === '/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*'
    });

    const send = () => {
      const payload = { id: Date.now(), message: `Server time: ${new Date().toISOString()}` };
      res.write(`data: ${JSON.stringify(payload)}\n\n`);
    };

    send();
    const intervalId = setInterval(send, 1000);

    req.on('close', () => clearInterval(intervalId));
  } else {
    res.writeHead(404);
    res.end();
  }
});

server.listen(PORT, () => {
  console.log(`SSE server listening on http://localhost:${PORT}/events`);
}); 