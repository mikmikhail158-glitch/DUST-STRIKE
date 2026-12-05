// Dust Strike: один сервер и для игры (страница), и для мультиплеера (WebSocket).
// Нужен только Node.js 18+, внешних пакетов нет. Запуск: node server.js
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const rooms = new Map();
let nid = 1;
const srv = http.createServer((q, r) => {
  if (q.url === '/health') { r.writeHead(200, { 'content-type': 'text/plain' }); return r.end('ok ' + rooms.size); }
  try {
    // отдаём игру; в ней адрес сервера = тот же сайт
    let html = fs.readFileSync(path.join(__dirname, 'dust-strike.html'), 'utf8').replace("const DEFAULT_SERVER=''", "const DEFAULT_SERVER='auto'");
    r.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    r.end(html);
  } catch (e) { r.writeHead(500); r.end('dust-strike.html not found'); }
});
srv.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' +
    crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  const c = { sock, id: nid++, buf: Buffer.alloc(0), room: null, role: null };
  sock.setNoDelay(true);
  sock.on('data', d => { c.buf = Buffer.concat([c.buf, d]); parse(c); });
  sock.on('close', () => drop(c));
  sock.on('error', () => drop(c));
});
function send(c, o) {
  if (!c || c.sock.destroyed) return;
  const p = Buffer.from(JSON.stringify(o)), n = p.length;
  let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  c.sock.write(Buffer.concat([h, p]));
}
function parse(c) {
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const op = b[0] & 15, masked = !!(b[1] & 128);
    let n = b[1] & 127, o = 2;
    if (n === 126) { if (b.length < 4) return; n = b.readUInt16BE(2); o = 4; }
    else if (n === 127) { if (b.length < 10) return; n = Number(b.readBigUInt64BE(2)); o = 10; }
    if (n > 1e6) { c.sock.destroy(); return; }
    const need = o + (masked ? 4 : 0) + n;
    if (b.length < need) return;
    let p = b.slice(o + (masked ? 4 : 0), need);
    if (masked) { const k = b.slice(o, o + 4); p = Buffer.from(p); for (let i = 0; i < p.length; i++) p[i] ^= k[i & 3]; }
    c.buf = b.slice(need);
    if (op === 8) { c.sock.end(); return; }
    if (op === 9) { c.sock.write(Buffer.concat([Buffer.from([0x8a, p.length]), p])); continue; }
    if (op === 1) { try { handle(c, JSON.parse(p.toString())); } catch (e) {} }
  }
}
const list = () => [...rooms.values()].map(r => ({ code: r.code, mode: r.mode, host: r.hostName, n: r.clients.size + 1 }));
function handle(c, m) {
  if (m.t === 'list') return send(c, { t: 'list', rooms: list() });
  if (m.t === 'create') {
    const code = String(m.code || '').toUpperCase().slice(0, 12);
    if (code.length < 3) return send(c, { t: 'err', m: 'Код — минимум 3 символа' });
    if (rooms.has(code)) return send(c, { t: 'err', m: 'Такой код уже занят' });
    const room = { code, mode: m.mode === 'bomb' ? 'bomb' : 'dm', host: c, hostName: String(m.name || 'Игрок').slice(0, 14), clients: new Map() };
    rooms.set(code, room); c.room = room; c.role = 'host';
    return send(c, { t: 'created', id: c.id, code });
  }
  if (m.t === 'join') {
    const room = rooms.get(String(m.code || '').toUpperCase());
    if (!room) return send(c, { t: 'err', m: 'Сервер с таким кодом не найден' });
    if (room.clients.size >= 9) return send(c, { t: 'err', m: 'Сервер заполнен' });
    c.room = room; c.role = 'client'; room.clients.set(c.id, c);
    send(c, { t: 'joined', id: c.id, code: room.code, mode: room.mode, hostName: room.hostName });
    return send(room.host, { t: 'peer', join: true, id: c.id, name: String(m.name || 'Игрок').slice(0, 14), team: m.team === 'CT' ? 'CT' : 'T' });
  }
  const room = c.room;
  if (!room) return;
  if (m.t === 'toHost' && c.role === 'client') return send(room.host, { t: 'd', from: c.id, d: m.d });
  if (c.role !== 'host') return;
  if (m.t === 'toAll') { for (const cl of room.clients.values()) send(cl, { t: 'd', d: m.d }); return; }
  if (m.t === 'toOne') return send(room.clients.get(m.to), { t: 'd', d: m.d });
}
function drop(c) {
  if (c.dropped) return; c.dropped = true;
  const room = c.room;
  if (!room) return;
  if (c.role === 'host') { for (const cl of room.clients.values()) send(cl, { t: 'closed' }); rooms.delete(room.code); }
  else { room.clients.delete(c.id); send(room.host, { t: 'peer', join: false, id: c.id }); }
}
setInterval(() => { for (const r of rooms.values()) for (const c of [r.host, ...r.clients.values()]) if (!c.sock.destroyed) c.sock.write(Buffer.from([0x89, 0])); }, 25000);
const port = process.env.PORT || 8080;
srv.listen(port, () => console.log('Dust Strike: http://localhost:' + port));
