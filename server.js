/* World Battle Royale — multiplayer server for Render.
   HTTP:  GET /health  -> "ok"   (used by Render + the game to wake the server)
          GET /         -> the game itself (public/index.html), so friends can just open the Render URL
   WS:    JSON messages. Host = the creator (identified by hostId, never needs the code again).
          Guests must enter the 6-digit code each time; their profile (money, level, weapons, boats…) is
          stored here under  room code + player name  and restored when they re-join. */
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DATA_DIR = path.resolve(process.env.DATA_DIR || './data'), DB_FILE = path.join(DATA_DIR, 'rooms.json');
const MAX_PLAYERS = 8, MAX_BUILDS = 800, MAX_PROFILE = 200 * 1024, ROOM_TTL = 90 * 24 * 3600 * 1000;
const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET,OPTIONS', 'Access-Control-Allow-Headers': '*' };

/* ---------- persistence ---------- */
let rooms = {}; // code -> {code, hostId, hostName, world:{builds,boats,hour,day}, hostPos, guests:{nameKey:{name,data,at}}, last}
try { fs.mkdirSync(DATA_DIR, { recursive: true }); rooms = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch (e) { rooms = {}; }
let dirty = false, saving = false;
function markDirty() { dirty = true; }
function flush() {
  if (!dirty || saving) return; dirty = false; saving = true; const tmp = DB_FILE + '.tmp';
  fs.writeFile(tmp, JSON.stringify(rooms), err => { if (err) { saving = false; dirty = true; console.error('save failed', err.message); return; } fs.rename(tmp, DB_FILE, () => { saving = false; }); });
}
setInterval(flush, 2000);
function flushSync() { try { fs.writeFileSync(DB_FILE, JSON.stringify(rooms)); } catch (e) { } }
process.on('SIGTERM', () => { flushSync(); process.exit(0); }); process.on('SIGINT', () => { flushSync(); process.exit(0); });
setInterval(() => { const now = Date.now(); for (const c of Object.keys(rooms)) if (now - (rooms[c].last || 0) > ROOM_TTL && !live.has(c)) { delete rooms[c]; markDirty(); } }, 3600 * 1000);

/* ---------- runtime ---------- */
const live = new Map(); // code -> {clients: Map(id -> client), sim}
let idCounter = 0;
const newId = () => 'p' + (++idCounter).toString(36) + Math.random().toString(36).slice(2, 6);
const nameKey = n => String(n || '').trim().toLowerCase().slice(0, 16);
const cleanName = n => String(n || 'Player').replace(/[<>&"]/g, '').trim().slice(0, 16) || 'Player';
function newCode() { for (let i = 0; i < 200; i++) { const c = String(100000 + Math.floor(Math.random() * 900000)); if (!rooms[c]) return c; } return null; }
function lr(code) { let r = live.get(code); if (!r) { r = { clients: new Map(), sim: null }; live.set(code, r); } return r; }
function send(ws, o) { if (ws.readyState === 1) ws.send(JSON.stringify(o)); }
function bcast(code, o, exceptId) { const r = live.get(code); if (!r) return; const s = JSON.stringify(o); for (const [id, c] of r.clients) if (id !== exceptId && c.ws.readyState === 1) c.ws.send(s); }
function plist(code) { const r = live.get(code); return r ? [...r.clients.values()].map(c => ({ id: c.id, name: c.name, host: c.host, skin: c.skin, pack: c.pack })) : []; }
function pickSim(code) { // host if online, else the longest-connected guest
  const r = live.get(code); if (!r) return; let best = null; for (const c of r.clients.values()) { if (c.host) { best = c; break; } if (!best || c.joined < best.joined) best = c; }
  const id = best ? best.id : null; if (id !== r.sim) { r.sim = id; bcast(code, { k: 'sim', id }); }
}
function playerList(code) { return plist(code); }

/* ---------- apply world ops ---------- */
function applyBuild(room, d) {
  const w = room.world; w.builds = w.builds || [];
  if (d.op === 'add' && Array.isArray(d.d) && d.d.length >= 7) {
    const b = d.d.map((v, i) => i === 0 ? String(v) : +v); if (b.some((v, i) => i && !isFinite(v))) return;
    if (w.builds.some(x => x[0] === b[0] && Math.abs(x[2] - b[2]) < .1 && Math.abs(x[3] - b[3]) < .1 && Math.abs(x[4] - b[4]) < .1 && x[6] === b[6])) return;
    if (w.builds.length < MAX_BUILDS) { w.builds.push(b); markDirty(); }
  } else if (d.op === 'del' && Array.isArray(d.d)) {
    const [ty, x, z, ly] = d.d, j = w.builds.findIndex(b => b[0] === ty && Math.abs(b[2] - x) < .1 && Math.abs(b[3] - z) < .1 && Math.abs(b[4] - ly) < .1); if (j >= 0) { w.builds.splice(j, 1); markDirty(); }
  }
}

/* ---------- http ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.ico': 'image/x-icon', '.json': 'application/json' };
const server = http.createServer((req, res) => {
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { ...CORS, 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url === '/stats') { res.writeHead(200, { ...CORS, 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ rooms: Object.keys(rooms).length, live: [...live.entries()].map(([c, r]) => ({ code: c, players: r.clients.size })) })); }
  let f = url === '/' ? '/index.html' : url; f = path.normalize(f).replace(/^(\.\.[/\\])+/, ''); const fp = path.join(__dirname, 'public', f);
  if (!fp.startsWith(path.join(__dirname, 'public'))) { res.writeHead(403, CORS); return res.end(); }
  fs.readFile(fp, (err, buf) => { if (err) { res.writeHead(404, CORS); return res.end('not found'); } res.writeHead(200, { ...CORS, 'Content-Type': MIME[path.extname(fp)] || 'application/octet-stream', 'Cache-Control': 'no-cache' }); res.end(buf); });
});

/* ---------- websocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: 512 * 1024 });
const RELAY = new Set(['st', 'shot', 'hit', 'killed', 'build', 'vreq', 'vans', 'kick', 'chat', 'en', 'ehit', 'ekill', 'edead', 'sts', 'rtc', 'dead', 'wboats']);
wss.on('connection', ws => {
  ws.alive = true; ws.on('pong', () => { ws.alive = true; }); const me = { ws, id: null, code: null, host: false, name: '', joined: Date.now() };
  ws.on('message', raw => {
    let d; try { d = JSON.parse(raw); } catch (e) { return; } if (!d || typeof d.k !== 'string') return;
    if (d.k === 'pg') return send(ws, { k: 'pn', t: d.t });
    if (!me.code) return onFirst(me, d);
    const room = rooms[me.code]; if (!room) return; room.last = Date.now();
    if (d.k === 'save') { if (!me.host) { const s = JSON.stringify(d.data || {}); if (s.length < MAX_PROFILE) { room.guests[nameKey(me.name)] = { name: me.name, data: d.data, at: Date.now() }; markDirty(); } } return; }
    if (d.k === 'world') { if (me.host) { const w = room.world; if (Array.isArray(d.builds) && d.full) w.builds = d.builds.slice(0, MAX_BUILDS); if (Array.isArray(d.boats)) w.boats = d.boats.slice(0, 12); if (isFinite(d.hour)) w.hour = d.hour; if (isFinite(d.day)) w.day = d.day; markDirty(); } return; }
    if (!RELAY.has(d.k)) return;
    if (d.k === 'st') { if (me.host && isFinite(d.x)) room.hostPos = { x: d.x, y: d.y, z: d.z }; d.from = me.id; if (d.pg !== undefined) { } bcast(me.code, d, me.id); return; }
    if (d.k === 'build') applyBuild(room, d);
    d.from = me.id;
    if (d.to) { const r = live.get(me.code), c = r && r.clients.get(d.to); if (c) send(c.ws, d); return; }
    bcast(me.code, d, me.id);
  });
  ws.on('close', () => onClose(me)); ws.on('error', () => { });
});
function attach(me, code, host, d) {
  const r = lr(code); me.id = newId(); me.code = code; me.host = host; me.name = cleanName(d.name); me.skin = d.skin | 0; me.pack = d.pack | 0; me.joined = Date.now(); r.clients.set(me.id, me);
}
function onFirst(me, d) {
  const ws = me.ws;
  if (d.k === 'create' || d.k === 'enter') {
    const hostId = String(d.hostId || '').slice(0, 64); if (hostId.length < 8) return send(ws, { k: 'err', e: 'badhost' });
    let code = d.k === 'enter' ? String(d.code || '') : null, room = code ? rooms[code] : null, restored = false;
    if (room && room.hostId !== hostId) return send(ws, { k: 'err', e: 'badhost' });
    if (!room) { // create new (or recreate a wiped room, keeping the old code when still free)
      if (!/^\d{6}$/.test(code || '') || rooms[code]) code = newCode(); if (!code) return send(ws, { k: 'err', e: 'busy' });
      room = rooms[code] = { code, hostId, hostName: cleanName(d.name), world: { builds: Array.isArray(d.world && d.world.builds) ? d.world.builds.slice(0, MAX_BUILDS) : [], boats: [], hour: 9, day: 1 }, hostPos: null, guests: {}, created: Date.now(), last: Date.now() };
      restored = d.k === 'enter'; markDirty();
    }
    const r = lr(code); for (const c of [...r.clients.values()]) if (c.host) { send(c.ws, { k: 'err', e: 'replaced' }); try { c.ws.close(); } catch (e) { } r.clients.delete(c.id); }
    attach(me, code, true, d); room.hostName = me.name; room.last = Date.now(); markDirty(); pickSim(code);
    send(ws, { k: d.k === 'create' ? 'created' : 'entered', id: me.id, code, restored, world: room.world, players: plist(code), sim: r.sim });
    bcast(code, { k: 'join', p: { id: me.id, name: me.name, host: true, skin: me.skin, pack: me.pack } }, me.id);
    return;
  }
  if (d.k === 'join') {
    const code = String(d.code || ''), room = rooms[code]; if (!/^\d{6}$/.test(code) || !room) return send(ws, { k: 'err', e: 'nocode' });
    const name = cleanName(d.name), r = lr(code);
    if (r.clients.size >= MAX_PLAYERS) return send(ws, { k: 'err', e: 'full' });
    for (const c of r.clients.values()) if (nameKey(c.name) === nameKey(name)) return send(ws, { k: 'err', e: 'nameused' });
    attach(me, code, false, { name, skin: d.skin, pack: d.pack }); room.last = Date.now(); pickSim(code);
    const g = room.guests[nameKey(name)];
    send(ws, { k: 'joined', id: me.id, code, world: room.world, hostPos: room.hostPos, hostName: room.hostName, saved: g ? g.data : null, players: plist(code), sim: r.sim });
    bcast(code, { k: 'join', p: { id: me.id, name: me.name, host: false, skin: me.skin, pack: me.pack } }, me.id);
    return;
  }
  send(ws, { k: 'err', e: 'proto' });
}
function onClose(me) {
  if (!me.code) return; const r = live.get(me.code); if (!r) return; if (r.clients.get(me.id) !== me) return; r.clients.delete(me.id);
  bcast(me.code, { k: 'leave', id: me.id }); if (!r.clients.size) live.delete(me.code); else pickSim(me.code);
}
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) { } } }, 25000);
server.listen(PORT, () => console.log('WBR server on', PORT, 'data in', DATA_DIR));
