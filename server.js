/* ==========================================================================
   墟龙纪 · 联机决斗服务端
   --------------------------------------------------------------------------
   一个文件干三件事：
     1. 房间   —— 建房 / 输码进房 / 准备 / 开局 / 结算
     2. 信令   —— 帮两台手机交换 WebRTC 的 offer / answer / ICE，让它们自己直连
     3. 中继   —— 直连连不上的时候，位置包从这里过一手，别让这局打不成

   优先直连，直连挂了才走中继。服务端永远只当"介绍人"和"备胎"，
   正常对局里它不碰你的位置包。
   ========================================================================== */

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const ROOM_TTL = 60 * 1000;        // 房间空了多久后销毁
const MAX_PLAYERS = 2;             // 先做 1v1
const POS_PER_SEC = 30;            // 每条连接每秒最多 30 个位置包，超了丢
const MAX_ROOMS = 500;             // 免费档 512MB，兜个上限

/* ------------------------------------------------------------------ 房间表 */

const rooms = new Map();  // code -> room

function newCode() {
  let code;
  do {
    code = String(crypto.randomInt(100000, 1000000));
  } while (rooms.has(code));
  return code;
}

function makeRoom(mode) {
  const code = newCode();
  const room = {
    code,
    mode: mode || 'classic',
    host: null,
    players: [],          // {id, name, ready, ws, finished, score, lastPos}
    started: false,
    startAt: 0,
    deadline: 0,
    emptyAt: 0
  };
  rooms.set(code, room);
  return room;
}

function roomView(room) {
  return {
    code: room.code,
    mode: room.mode,
    host: room.host,
    started: room.started,
    startAt: room.startAt,
    players: room.players.map(p => ({
      id: p.id, name: p.name, ready: p.ready, score: p.score, finished: p.finished
    }))
  };
}

function broadcast(room, msg, exceptId) {
  const raw = JSON.stringify(msg);
  for (const p of room.players) {
    if (p.id === exceptId) continue;
    if (p.ws && p.ws.readyState === 1) p.ws.send(raw);
  }
}

function send(ws, msg) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function dropPlayer(room, player) {
  room.players = room.players.filter(p => p.id !== player.id);
  if (room.host === player.id) {
    room.host = room.players[0] ? room.players[0].id : null;
  }
  if (!room.players.length) {
    room.emptyAt = Date.now();
  } else {
    broadcast(room, { t: 'room', room: roomView(room) });
  }
}

/* ------------------------------------------------------------------ HTTP */

const server = http.createServer((req, res) => {
  // 健康检查：Render 用这个判断服务是否活着
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify({
      ok: true,
      rooms: rooms.size,
      players: [...rooms.values()].reduce((n, r) => n + r.players.length, 0),
      up: Math.round(process.uptime())
    }));
  }
  // 给浏览器一个纯文本提示，直接点进来也不会 404 得很奇怪
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('墟龙纪联机服务正在运行。房间数 ' + rooms.size + '\n');
});

/* ------------------------------------------------------------------ WS */

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.player = null;
  ws.room = null;
  ws.posCount = 0;
  ws.posWindow = Date.now();

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (buf) => {
    let m;
    try { m = JSON.parse(buf.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;

    try { handle(ws, m); } catch (err) {
      send(ws, { t: 'err', msg: '服务端处理失败：' + err.message });
    }
  });

  ws.on('close', () => {
    const room = ws.room, player = ws.player;
    if (room && player) dropPlayer(room, player);
    ws.player = null; ws.room = null;
  });

  ws.on('error', () => {});
});

/* ------------------------------------------------------------------ 协议 */

function handle(ws, m) {
  switch (m.t) {

    /* 建房 ---------------------------------------------------------- */
    case 'create': {
      if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'err', msg: '房间满了，稍后再试' });
      // 一个连接只待在一个房间里
      if (ws.room && ws.player) dropPlayer(ws.room, ws.player);

      const room = makeRoom(m.mode);
      const player = {
        id: crypto.randomUUID().slice(0, 8),
        name: String(m.name || '房主').slice(0, 12),
        ready: true,               // 房主默认准备
        ws, finished: false, score: 0
      };
      room.host = player.id;
      room.players.push(player);
      ws.room = room; ws.player = player;

      send(ws, { t: 'joined', code: room.code, you: player.id, room: roomView(room) });
      break;
    }

    /* 进房 ---------------------------------------------------------- */
    case 'join': {
      const code = String(m.code || '').trim();
      const room = rooms.get(code);
      if (!room) return send(ws, { t: 'err', msg: '没找到这个房间，码对不对？' });
      if (room.started) return send(ws, { t: 'err', msg: '这局已经开了' });
      if (room.players.length >= MAX_PLAYERS) return send(ws, { t: 'err', msg: '房间满了' });
      if (ws.room && ws.player) dropPlayer(ws.room, ws.player);

      const player = {
        id: crypto.randomUUID().slice(0, 8),
        name: String(m.name || '对手').slice(0, 12),
        ready: false,
        ws, finished: false, score: 0
      };
      room.players.push(player);
      ws.room = room; ws.player = player;

      send(ws, { t: 'joined', code: room.code, you: player.id, room: roomView(room) });
      broadcast(room, { t: 'room', room: roomView(room) });
      break;
    }

    /* 准备 / 取消准备 ------------------------------------------------ */
    case 'ready': {
      if (!ws.room || !ws.player) return;
      ws.player.ready = m.on !== false;
      broadcast(ws.room, { t: 'room', room: roomView(ws.room) });
      tryStart(ws.room);
      break;
    }

    /* 主动开局（房主点开始，人数够了就行） ---------------------------- */
    case 'start': {
      const room = ws.room;
      if (!room || !ws.player || room.host !== ws.player.id) return;
      if (room.players.length < 2) return send(ws, { t: 'err', msg: '还差一个人' });
      beginRoom(room);
      break;
    }

    /* 离开 ---------------------------------------------------------- */
    case 'leave': {
      if (ws.room && ws.player) dropPlayer(ws.room, ws.player);
      ws.room = null; ws.player = null;
      send(ws, { t: 'left' });
      break;
    }

    /* WebRTC 信令：原样转给对方，服务端不看内容 ---------------------- */
    case 'signal': {
      const room = ws.room;
      if (!room || !ws.player) return;
      const target = room.players.find(p => p.id === m.to);
      if (!target) return;
      send(target.ws, { t: 'signal', from: ws.player.id, data: m.data });
      break;
    }

    /* 位置包：只在没有直连的时候才会走到这儿 -------------------------- */
    case 'pos': {
      const room = ws.room;
      if (!room || !ws.player || !room.started) return;

      // 限流：单连接每秒 30 包，防止有人拿脚本刷
      const now = Date.now();
      if (now - ws.posWindow > 1000) { ws.posWindow = now; ws.posCount = 0; }
      if (++ws.posCount > POS_PER_SEC) return;

      broadcast(room, { t: 'pos', from: ws.player.id, d: m.d }, ws.player.id);
      break;
    }

    /* 完赛 ---------------------------------------------------------- */
    case 'finish': {
      const room = ws.room;
      if (!room || !ws.player) return;
      ws.player.finished = true;
      ws.player.score = Number(m.score) || 0;
      broadcast(room, { t: 'room', room: roomView(room) });
      if (room.players.length && room.players.every(p => p.finished)) {
        broadcast(room, { t: 'over', room: roomView(room) });
        room.started = false;
        room.players.forEach(p => { p.finished = false; p.score = 0; });
        broadcast(room, { t: 'room', room: roomView(room) });
      }
      break;
    }

    /* 再打一局 ------------------------------------------------------ */
    case 'again': {
      const room = ws.room;
      if (!room) return;
      room.players.forEach(p => { p.ready = (p.id === room.host); p.finished = false; p.score = 0; });
      room.started = false;
      broadcast(room, { t: 'room', room: roomView(room) });
      break;
    }

    /* 心跳 ---------------------------------------------------------- */
    case 'ping':
      send(ws, { t: 'pong', ts: m.ts || 0 });
      break;

    default:
      break;
  }
}

function tryStart(room) {
  if (room.started) return;
  if (room.players.length < 2) return;
  const host = room.players.find(p => p.id === room.host);
  if (!host || !host.ready) return;
  if (!room.players.every(p => p.ready)) return;
  beginRoom(room);
}

function beginRoom(room) {
  room.started = true;
  room.startAt = Date.now() + 1200;   // 给两边 1.2 秒准备，同一时刻起跑
  room.players.forEach(p => { p.finished = false; p.score = 0; });
  broadcast(room, { t: 'start', at: room.startAt, mode: room.mode, room: roomView(room) });
}

/* ------------------------------------------------------------------ 定时 */

// 心跳：25 秒一下，顺便把死连接清掉。也让 Render 看到流量、别睡过去
setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 25000);

// 清理空房间
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (!room.players.length && room.emptyAt && now - room.emptyAt > ROOM_TTL) {
      rooms.delete(code);
    }
  }
}, 15000);

server.listen(PORT, () => {
  console.log('墟龙纪联机服务已启动 → http://localhost:' + PORT);
  console.log('WebSocket 路径：/ws  健康检查：/health');
});

module.exports = { server, rooms };