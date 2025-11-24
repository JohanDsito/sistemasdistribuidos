const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = 8090;

// ❌ NUNCA declares __dirname: ya existe en CommonJS
// const __dirname = __dirname;

const server = http.createServer((req, res) => {
  const filePath = path.join(__dirname, 'chat.html');

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(500, { 'Content-Type': 'text/plain' });
      res.end('Error al cargar chat.html');
      return;
    }

    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(data);
  });
});

server.listen(PORT, () =>
  console.log(`[client] Sirviendo chat.html en http://localhost:${PORT}/`)
);
