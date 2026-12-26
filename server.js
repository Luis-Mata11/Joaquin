// Servidor LAN de Joaquín: sirve joaquin.html y reparte mensajes entre jugadores.
// Uso:  node server.js        (puerto 3000; otro: PORT=4000 node server.js)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), os = require('os');
const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  fs.readFile(path.join(__dirname, 'joaquin.html'), (e, d) => {
    if (e) { res.writeHead(404); return res.end('Falta joaquin.html junto a server.js'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(d);
  });
});

// ---------- WebSocket mínimo (RFC 6455), sin dependencias ----------
function frame(data, op = 1) {
  const p = Buffer.isBuffer(data) ? data : Buffer.from(data), n = p.length;
  let h;
  if (n < 126) h = Buffer.from([128 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 128 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 128 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
const send = (c, o) => { try { c.sock.write(frame(JSON.stringify(o))); } catch (e) {} };

function parse(c) {
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const op = b[0] & 15, masked = b[1] & 128;
    let len = b[1] & 127, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (masked) off += 4;
    if (b.length < off + len) return;
    let p = Buffer.from(b.slice(off, off + len));
    if (masked) { const m = b.slice(off - 4, off); for (let i = 0; i < p.length; i++) p[i] ^= m[i & 3]; }
    c.buf = b.slice(off + len);
    if (op === 8) { c.sock.end(); return; }
    if (op === 9) c.sock.write(frame(p, 10));
    else if (op === 1) onMsg(c, p.toString());
  }
}

// ---------- salas ----------
const rooms = {};
const peers = r => r.c.map(x => !!x);
function bcast(r, o) { r.c.forEach(x => x && send(x, o)); }

function join(c, code) {
  const r = rooms[code];
  if (!r) return send(c, { t: 'err', s: 'Sala no encontrada' });
  if (r.locked) return send(c, { t: 'err', s: 'La partida ya empezó' });
  const slot = r.c.findIndex(x => !x);
  if (slot < 0) return send(c, { t: 'err', s: 'Sala llena (máximo 4)' });
  r.c[slot] = c; c.room = code; c.slot = slot;
  send(c, { t: 'room', code, slot, host: r.host });
  bcast(r, { t: 'peers', list: peers(r), host: r.host });
}
function leave(c) {
  const r = rooms[c.room];
  if (!r) return;
  r.c[c.slot] = null;
  if (c.slot === r.host) { bcast(r, { t: 'closed' }); r.c.forEach(x => x && (x.room = null)); delete rooms[c.room]; }
  else bcast(r, { t: 'peers', list: peers(r), host: r.host });
  c.room = null;
}
function onMsg(c, s) {
  let m; try { m = JSON.parse(s); } catch (e) { return; }
  if (m.t === 'ping') return;
  if (m.t === 'create' && !c.room) {
    let code; do { code = String(1000 + Math.floor(Math.random() * 9000)); } while (rooms[code]);
    rooms[code] = { c: [null, null, null, null], host: 0, locked: false };
    join(c, code);
  } else if (m.t === 'join' && !c.room) join(c, String(m.code));
  else if (c.room && rooms[c.room]) {
    const r = rooms[c.room];
    if (m.t === 'lock') { if (c.slot === r.host) r.locked = !!m.v; return; }
    if (m.t === 'kick') {
      const x = c.slot === r.host && m.s !== r.host && r.c[m.s];
      if (x) { send(x, { t: 'kicked' }); leave(x); }
      return;
    }
    const to = m.to; delete m.to; m.from = c.slot;
    if (to === 'all') r.c.forEach(x => x && x !== c && send(x, m));
    else { const x = r.c[to]; x && send(x, m); }
  }
}

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' +
    crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  const c = { sock, buf: Buffer.alloc(0), room: null, slot: -1 };
  sock.setNoDelay(true);
  sock.on('data', d => { c.buf = Buffer.concat([c.buf, d]); parse(c); });
  sock.on('close', () => leave(c));
  sock.on('error', () => sock.destroy());
});

// Mantiene vivas las conexiones detrás de proxies (Render, etc.)
setInterval(() => { for (const r of Object.values(rooms)) r.c.forEach(x => { try { x && x.sock.write(frame('', 9)); } catch (e) {} }); }, 25000);

server.listen(PORT, '0.0.0.0', () => {
  console.log('\n  Joaquín · servidor LAN listo (puerto ' + PORT + ')\n');
  console.log('  Abre en cada dispositivo de la red:');
  for (const list of Object.values(os.networkInterfaces()))
    for (const i of list) if (i.family === 'IPv4' && !i.internal) console.log('    http://' + i.address + ':' + PORT);
  console.log('\n  Anfitrión: "Crear sala" -> comparte el código de 4 dígitos.\n');
});
