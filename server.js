// F1 27 3D - オンライン対戦サーバー
// index.html の配信 と WebSocket(ルーム管理・状態中継)を1つのサーバーで行う
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 10;   // ゲーム側 MAX_GRID_CARS と同じ
const CIRCUIT_COUNT = 10; // ゲーム側 CIRCUITS の数

const INDEX = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  fs.readFile(INDEX, (err, data) => {
    if (err) { res.writeHead(500); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server });
const rooms = new Map(); // code -> { code, host, cfg, started, players: Map(id -> {id,name,team,ws}) }
let nextId = 1;

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function broadcast(room, obj, exceptId) {
  const msg = JSON.stringify(obj);
  for (const p of room.players.values()) {
    if (p.id !== exceptId && p.ws.readyState === 1) p.ws.send(msg);
  }
}
function newCode() {
  let code;
  do { code = String(Math.floor(100000 + Math.random() * 900000)); } while (rooms.has(code));
  return code;
}
function playerList(room) {
  return [...room.players.values()].map(p => ({ id: p.id, name: p.name, team: p.team }));
}
function sendLobby(room) {
  broadcast(room, { t: 'lobby', code: room.code, host: room.host, cfg: room.cfg, players: playerList(room) });
}
function cleanName(n) { return String(n || 'PLAYER').slice(0, 12); }
function cleanTeam(t) { return ((t | 0) % 10 + 10) % 10; }
function cleanCfg(c) {
  c = c || {};
  return {
    laps: [3, 5, 10].includes(c.laps) ? c.laps : (Number.isFinite(c.laps) ? Math.min(Math.max(c.laps | 0, 1), 20) : 3),
    diff: Math.min(Math.max(c.diff | 0, 0), 3),
    wx: Math.min(Math.max(c.wx | 0, 0), 3),
    circuit: Number.isInteger(c.circuit) ? c.circuit : -1
  };
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  const id = ws.playerId;
  room.players.delete(id);
  ws.room = null;
  if (room.players.size === 0) { rooms.delete(room.code); return; }
  broadcast(room, { t: 'left', id });
  if (room.host === id) {
    room.host = room.players.keys().next().value;
    broadcast(room, { t: 'host', id: room.host });
  }
  if (!room.started) sendLobby(room);
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.room = null;
  ws.playerId = nextId++;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    const room = ws.room;

    switch (m.t) {
      case 'create': {
        if (room) leaveRoom(ws);
        const code = newCode();
        const r = { code, host: ws.playerId, cfg: cleanCfg(m.cfg), started: false, players: new Map() };
        r.players.set(ws.playerId, { id: ws.playerId, name: cleanName(m.name), team: cleanTeam(m.team), ws });
        rooms.set(code, r);
        ws.room = r;
        send(ws, { t: 'joined', id: ws.playerId });
        sendLobby(r);
        break;
      }
      case 'join': {
        const r = rooms.get(String(m.code));
        if (!r) return send(ws, { t: 'err', msg: 'そのルームコードの部屋は見つかりません' });
        if (r.started) return send(ws, { t: 'err', msg: 'この部屋はすでにレース中です' });
        if (r.players.size >= MAX_PLAYERS) return send(ws, { t: 'err', msg: 'この部屋は満員です' });
        if (room) leaveRoom(ws);
        r.players.set(ws.playerId, { id: ws.playerId, name: cleanName(m.name), team: cleanTeam(m.team), ws });
        ws.room = r;
        send(ws, { t: 'joined', id: ws.playerId });
        sendLobby(r);
        break;
      }
      case 'leave':
        leaveRoom(ws);
        break;
      case 'start': {
        if (!room || room.host !== ws.playerId || room.started) return;
        room.started = true;
        // コースはサーバーで確定させて全員同じにする
        if (!(room.cfg.circuit >= 0 && room.cfg.circuit < CIRCUIT_COUNT)) {
          room.cfg.circuit = Math.floor(Math.random() * CIRCUIT_COUNT);
        }
        broadcast(room, { t: 'start', cfg: room.cfg, host: room.host, humans: playerList(room) });
        break;
      }
      case 'st': // 自車の状態を他の全員へ
        if (room && m.d) broadcast(room, { t: 'st', d: m.d }, ws.playerId);
        break;
      case 'cpu': // CPU車の状態はホストからのみ中継
        if (room && room.host === ws.playerId && Array.isArray(m.d)) {
          broadcast(room, { t: 'cpu', wx: m.wx, d: m.d }, ws.playerId);
        }
        break;
    }
  });

  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => {});
});

// 接続が切れたクライアントの掃除 + Render側のアイドル切断対策
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

// 全員が抜けずにレースが終わった部屋でも、次回また始められるようにする:
// レース中に全員がleaveすれば部屋ごと削除される(上のleaveRoom)

server.listen(PORT, () => console.log('F1 server listening on ' + PORT));
