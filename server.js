'use strict';
/*
 * STRIKEFORGE - servidor multiplayer (Node + WebSocket)
 * Lobby compartilhado, salas por codigo, matchmaking, equipes,
 * sincronizacao de movimento/arma/tiro, vida/pontuacao no servidor,
 * inicio/fim de partida e reconexao por token. Sem bots.
 *
 * Protocolo (JSON por WebSocket):
 *  cliente -> {t:'hello', nick, token?}        entra / reconecta
 *  cliente -> {t:'lobby'}                      lista salas + fila
 *  cliente -> {t:'create', mode, max}          cria sala (vira dono)
 *  cliente -> {t:'join', code}                 entra numa sala
 *  cliente -> {t:'quick'}                      matchmaking (fila)
 *  cliente -> {t:'leave'}                      sai da sala/fila
 *  cliente -> {t:'team', team}                 troca de equipe (0/1)
 *  cliente -> {t:'ready', ready}               pronto / nao pronto
 *  cliente -> {t:'start'}                      dono inicia a partida
 *  cliente -> {t:'state', p:[x,y,z], ry, anim, weapon, crouch}
 *  cliente -> {t:'shoot', weapon, from, dir}   tiro (repassado)
 *  cliente -> {t:'reload'}                     recarga (repassada)
 *  cliente -> {t:'hit', target, dmg, weapon}   acerto (servidor valida vida)
 *  cliente -> {t:'chat', text}
 *  servidor -> welcome / lobby / room / queue / start / state / shoot /
 *              reload / damage / kill / end / chat / error / pong
 */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 20;          // por sala
const MATCH_MIN = 2;             // minimo p/ matchmaking montar sala
const MATCH_WAIT_MS = 8000;      // espera na fila antes de montar com quem tem
const RECONNECT_MS = 120000;     // guarda o lugar por 2 min se cair
const TICK_MS = 50;              // 20 envios de estado por segundo
const MATCH_MS = 15 * 60 * 1000; // duracao maxima da partida

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      ok: true, game: 'STRIKEFORGE', online: players.size,
      rooms: rooms.size, queue: queue.length,
    }));
  } else { res.writeHead(404); res.end(); }
});
const wss = new WebSocketServer({ server });

const players = new Map(); // id -> player
const tokens = new Map();  // token -> id (reconexao)
const rooms = new Map();   // code -> room
let queue = [];            // ids esperando matchmaking
let queueTimer = null;

const uid = () => crypto.randomBytes(6).toString('hex');
const code4 = () => {
  const abc = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  let c; do { c = Array.from({ length: 4 }, () => abc[crypto.randomInt(abc.length)]).join(''); }
  while (rooms.has(c));
  return c;
};
const cleanNick = (n) => String(n || 'JOGADOR').replace(/[^\w\- ]/g, '').trim().slice(0, 16) || 'JOGADOR';
const num = (v, d = 0) => (Number.isFinite(+v) ? +v : d);
const vec = (v) => [num(v && v[0]), num(v && v[1]), num(v && v[2])];

function send(p, obj) { if (p && p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(obj)); }
function roomOf(p) { return p && p.room ? rooms.get(p.room) : null; }
function publicPlayer(p) {
  return { id: p.id, nick: p.nick, team: p.team, ready: p.ready, alive: p.alive,
           hp: p.hp, kills: p.kills, deaths: p.deaths, online: !!p.ws, weapon: p.weapon };
}
function roomInfo(r) {
  return { code: r.code, mode: r.mode, max: r.max, host: r.host, state: r.state,
           players: [...r.members].map(id => publicPlayer(players.get(id))).filter(Boolean) };
}
function broadcastRoom(r, obj, exceptId) {
  for (const id of r.members) if (id !== exceptId) send(players.get(id), obj);
}
function broadcastLobby() {
  const list = [...rooms.values()].filter(r => r.state === 'lobby')
    .map(r => ({ code: r.code, mode: r.mode, count: r.members.size, max: r.max }));
  for (const p of players.values()) if (!p.room) send(p, { t: 'lobby', rooms: list, online: players.size, queue: queue.length });
}
function syncRoom(r) { broadcastRoom(r, { t: 'room', room: roomInfo(r) }); }

function makeRoom(host, mode, max) {
  const r = { code: code4(), mode: mode === 'equipes' ? 'equipes' : 'solo',
              max: Math.min(MAX_PLAYERS, Math.max(2, num(max, 12) | 0)),
              host: host.id, members: new Set(), state: 'lobby', startedAt: 0, seed: crypto.randomInt(1e9) };
  rooms.set(r.code, r);
  return r;
}
function joinRoom(p, r) {
  leaveRoom(p, true);
  p.room = r.code; p.ready = false; p.alive = true; p.hp = 100; p.kills = 0; p.deaths = 0;
  const counts = [0, 0];
  for (const id of r.members) counts[players.get(id).team]++;
  p.team = r.mode === 'equipes' ? (counts[0] <= counts[1] ? 0 : 1) : 0;
  r.members.add(p.id);
  send(p, { t: 'room', room: roomInfo(r), you: p.id });
  syncRoom(r); broadcastLobby();
}
function leaveRoom(p, silent) {
  queue = queue.filter(id => id !== p.id);
  const r = roomOf(p); p.room = null; p.ready = false;
  if (!r) { if (!silent) broadcastLobby(); return; }
  r.members.delete(p.id);
  if (r.members.size === 0) rooms.delete(r.code);
  else {
    if (r.host === p.id) r.host = [...r.members][0];
    syncRoom(r); checkEnd(r);
  }
  if (!silent) broadcastLobby();
}
function startMatch(r) {
  if (r.state !== 'lobby' || r.members.size < 1) return;
  r.state = 'playing'; r.startedAt = Date.now();
  let i = 0;
  for (const id of r.members) {
    const p = players.get(id);
    p.alive = true; p.hp = 100; p.kills = 0; p.deaths = 0; p.spawn = i++;
  }
  broadcastRoom(r, { t: 'start', room: roomInfo(r), seed: r.seed, endsAt: r.startedAt + MATCH_MS });
  broadcastLobby();
}
function checkEnd(r) {
  if (r.state !== 'playing') return;
  const alive = [...r.members].map(id => players.get(id)).filter(p => p && p.alive);
  const timedOut = Date.now() - r.startedAt > MATCH_MS;
  let winner = null, done = timedOut;
  if (r.mode === 'equipes') {
    const teams = new Set(alive.map(p => p.team));
    if (teams.size <= 1 && r.members.size > 1) { done = true; winner = alive[0] ? 'EQUIPE ' + (alive[0].team + 1) : null; }
  } else if (alive.length <= 1 && r.members.size > 1) { done = true; winner = alive[0] ? alive[0].nick : null; }
  if (!done) return;
  r.state = 'lobby';
  const score = [...r.members].map(id => publicPlayer(players.get(id)))
    .sort((a, b) => b.kills - a.kills || a.deaths - b.deaths);
  broadcastRoom(r, { t: 'end', winner, score });
  for (const id of r.members) { const p = players.get(id); p.ready = false; p.alive = true; p.hp = 100; }
  syncRoom(r); broadcastLobby();
}
function tryMatchmaking() {
  queue = queue.filter(id => { const p = players.get(id); return p && p.ws && !p.room; });
  if (queue.length >= 8 || (queue.length >= MATCH_MIN && !queueTimer)) {
    if (queue.length >= 8) return formMatch();
    queueTimer = setTimeout(formMatch, MATCH_WAIT_MS);
  }
  broadcastLobby();
}
function formMatch() {
  clearTimeout(queueTimer); queueTimer = null;
  queue = queue.filter(id => { const p = players.get(id); return p && p.ws && !p.room; });
  if (queue.length < MATCH_MIN) { broadcastLobby(); return; }
  const group = queue.splice(0, 12);
  const host = players.get(group[0]);
  const r = makeRoom(host, 'solo', 12);
  for (const id of group) joinRoom(players.get(id), r);
  startMatch(r);
  tryMatchmaking();
}

wss.on('connection', (ws) => {
  let me = null;
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'hello') {
      const oldId = m.token && tokens.get(String(m.token));
      const old = oldId && players.get(oldId);
      if (old && !old.ws) {           // reconexao: mesmo jogador, mesma sala
        me = old; me.ws = ws; me.nick = cleanNick(m.nick) || me.nick;
        clearTimeout(me.dropTimer);
        send(me, { t: 'welcome', id: me.id, token: me.token, reconnected: true });
        const r = roomOf(me);
        if (r) { send(me, { t: 'room', room: roomInfo(r), you: me.id }); syncRoom(r); }
        else broadcastLobby();
        return;
      }
      me = { id: uid(), token: uid() + uid(), nick: cleanNick(m.nick), ws,
             room: null, team: 0, ready: false, alive: true, hp: 100,
             kills: 0, deaths: 0, weapon: '', state: null, dropTimer: null };
      players.set(me.id, me); tokens.set(me.token, me.id);
      send(me, { t: 'welcome', id: me.id, token: me.token });
      broadcastLobby();
      return;
    }
    if (!me) return;
    const r = roomOf(me);

    switch (m.t) {
      case 'ping': send(me, { t: 'pong', now: Date.now() }); break;
      case 'lobby': broadcastLobby(); break;
      case 'create': if (!r) joinRoom(me, makeRoom(me, m.mode, m.max)); break;
      case 'join': {
        const target = rooms.get(String(m.code || '').toUpperCase());
        if (!target) send(me, { t: 'error', msg: 'Sala nao encontrada' });
        else if (target.state !== 'lobby') send(me, { t: 'error', msg: 'Partida ja comecou' });
        else if (target.members.size >= target.max) send(me, { t: 'error', msg: 'Sala cheia' });
        else joinRoom(me, target);
        break;
      }
      case 'quick':
        if (!r && !queue.includes(me.id)) { queue.push(me.id); send(me, { t: 'queue', pos: queue.length }); tryMatchmaking(); }
        break;
      case 'leave': leaveRoom(me); send(me, { t: 'left' }); broadcastLobby(); break;
      case 'team':
        if (r && r.state === 'lobby' && r.mode === 'equipes') { me.team = m.team === 1 ? 1 : 0; syncRoom(r); }
        break;
      case 'ready': if (r) { me.ready = !!m.ready; syncRoom(r); } break;
      case 'start': if (r && r.host === me.id) startMatch(r); break;
      case 'state':
        me.state = { p: vec(m.p), ry: num(m.ry), anim: String(m.anim || '').slice(0, 24),
                     crouch: !!m.crouch, aim: !!m.aim };
        me.weapon = String(m.weapon || '').slice(0, 32);
        break;
      case 'shoot':
        if (r && r.state === 'playing' && me.alive)
          broadcastRoom(r, { t: 'shoot', id: me.id, weapon: String(m.weapon || '').slice(0, 32),
                             from: vec(m.from), dir: vec(m.dir) }, me.id);
        break;
      case 'reload':
        if (r && me.alive) broadcastRoom(r, { t: 'reload', id: me.id, weapon: me.weapon }, me.id);
        break;
      case 'hit': {
        if (!r || r.state !== 'playing' || !me.alive) break;
        const target = players.get(String(m.target || ''));
        if (!target || !target.alive || target.room !== r.code || target.id === me.id) break;
        if (r.mode === 'equipes' && target.team === me.team) break; // sem fogo amigo
        const dmg = Math.min(100, Math.max(1, num(m.dmg, 10)));
        target.hp = Math.max(0, target.hp - dmg);
        broadcastRoom(r, { t: 'damage', id: target.id, by: me.id, hp: target.hp, dmg });
        if (target.hp <= 0) {
          target.alive = false; target.deaths++; me.kills++;
          broadcastRoom(r, { t: 'kill', id: target.id, by: me.id, byNick: me.nick,
                             nick: target.nick, weapon: String(m.weapon || '').slice(0, 32) });
          checkEnd(r);
        }
        break;
      }
      case 'chat':
        if (r) broadcastRoom(r, { t: 'chat', id: me.id, nick: me.nick, text: String(m.text || '').slice(0, 160) });
        break;
    }
  });
  ws.on('close', () => {
    if (!me || me.ws !== ws) return;
    me.ws = null;
    const r = roomOf(me);
    if (r) syncRoom(r);
    me.dropTimer = setTimeout(() => {   // nao voltou: libera o lugar
      leaveRoom(me); players.delete(me.id); tokens.delete(me.token); broadcastLobby();
    }, RECONNECT_MS);
    broadcastLobby();
  });
});

// Estado de todos da sala, 20x por segundo (so quem esta jogando)
setInterval(() => {
  for (const r of rooms.values()) {
    if (r.state === 'playing') checkEnd(r);
    const states = [];
    for (const id of r.members) {
      const p = players.get(id);
      if (p && p.state) states.push({ id: p.id, ...p.state, weapon: p.weapon, hp: p.hp, alive: p.alive });
    }
    if (states.length) broadcastRoom(r, { t: 'states', players: states });
  }
}, TICK_MS);

server.listen(PORT, () => console.log('STRIKEFORGE servidor ouvindo na porta ' + PORT));
