// FF VOICE PARTY — servidor de sinalização, salas, amigos e chat.
// Node + ws. Estado 100% em memória (zera ao reiniciar o servidor):
// usuários conhecidos, salas, presença, convites. A voz em si é WebRTC
// ponto a ponto entre os aparelhos; aqui só passa sinalização e texto.
// Também hospeda a autoridade do THS LUDO (mensagens {t:'ludo'}): o servidor
// valida turno/peça, gera o dado e joga por bots/desconectados/abandonados.
// O relay 'game'/'game-to' (THS Party e Ludo antigo) segue intocado.
'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const LudoEngine = require('./ludo-engine');

const PORT = process.env.PORT || 8080;
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // sem 0/O/1/I/L
const MAX_ROOM_LIMIT = 8;
const EMPTY_ROOM_GRACE_MS = 45_000; // tempo pra reconectar numa sala que esvaziou
const MAX_CHAT_HISTORY = 50;
const MAX_INVITE_HISTORY = 30;
const MAX_GAME_DATA_BYTES = 32768;
const GAME_RATE_LIMIT = 300; // mensagens game/game-to por usuário...
const GAME_RATE_WINDOW_MS = 10_000; // ...nesta janela (desenho manda ~20/s)

// THS LUDO autoritativo. Os tempos são ajustáveis por env (testes aceleram);
// os padrões são os de produção.
function envMs(name, def) {
  const v = parseInt(process.env[name], 10);
  return Number.isFinite(v) && v >= 0 ? v : def;
}
const LUDO_BOT_MS = process.env.LUDO_BOT_MS == null ? null : envMs('LUDO_BOT_MS', 900);
const LUDO_BOT_ROLL_MS = LUDO_BOT_MS == null ? 900 : LUDO_BOT_MS;
const LUDO_BOT_MOVE_MS = LUDO_BOT_MS == null ? 700 : LUDO_BOT_MS;
const LUDO_IDLE_MS = envMs('LUDO_IDLE_MS', 60_000); // humano ocioso: servidor joga por ele
const LUDO_DISCONNECT_GRACE_MS = envMs('LUDO_DISCONNECT_GRACE_MS', 8_000);
const LUDO_RATE_LIMIT = 30; // ações ludo por usuário...
const LUDO_RATE_WINDOW_MS = 10_000; // ...nesta janela
const LUDO_COLORS = ['red', 'blue', 'yellow', 'green'];

function makeCode(len) {
  let out = '';
  const bytes = crypto.randomBytes(len);
  for (let i = 0; i < len; i++) out += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  return out;
}
const clean = (v, max) => String(v == null ? '' : v).trim().slice(0, max);
const now = () => Date.now();

// ---------- estado ----------
/** userId -> {userId,name,friendCode,avatar,ws,roomCode,lastSeen} */
const users = new Map();
/** friendCode -> userId */
const codeIndex = new Map();
/** userId -> Set<userId> (amizade mútua ao adicionar) */
const friendships = new Map();
/** roomCode -> room */
const rooms = new Map();
/** userId -> [convites] */
const inviteHistory = new Map();

function send(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) { /* socket morrendo */ }
  }
}
function sendToUser(userId, obj) {
  const u = users.get(userId);
  if (u && u.ws) send(u.ws, obj);
}
function err(ws, code, message) { send(ws, { t: 'error', code, message }); }

function publicUser(u) {
  return { userId: u.userId, name: u.name, friendCode: u.friendCode, avatar: u.avatar || null };
}
function presenceOf(u) {
  if (!u || !u.ws) return 'offline';
  return u.roomCode ? 'em-sala' : 'online';
}
function friendView(u) {
  return { ...publicUser(u), status: presenceOf(u), roomCode: u.ws ? u.roomCode : null };
}

function roomView(room, forUserId) {
  return {
    code: room.code,
    name: room.name,
    isPublic: room.isPublic,
    limit: room.limit,
    adminId: room.adminId,
    ownerId: room.adminId,
    createdAt: room.createdAt,
    members: [...room.members.values()].map(m => {
      const u = users.get(m.userId);
      return {
        userId: m.userId,
        name: u ? u.name : m.name,
        avatar: u ? u.avatar : null,
        friendCode: u ? u.friendCode : null,
        isAdmin: m.userId === room.adminId || room.coAdmins.has(m.userId),
        isOwner: m.userId === room.adminId,
        isCoAdmin: room.coAdmins.has(m.userId),
        muted: !!m.muted,
        adminMuted: !!m.adminMuted,
        camera: !!m.camera,
        joinedAt: m.joinedAt,
      };
    }),
    chat: room.chat,
    youAreAdmin: forUserId === room.adminId || room.coAdmins.has(forUserId),
    youAreOwner: forUserId === room.adminId,
    canInvite: forUserId === room.adminId || room.coAdmins.has(forUserId),
  };
}
function publicRoomsList() {
  return [...rooms.values()]
    .filter(r => r.isPublic && r.members.size > 0)
    .map(r => ({
      code: r.code, name: r.name, limit: r.limit,
      count: r.members.size,
      adminName: (users.get(r.adminId) || {}).name || '—',
    }))
    .sort((a, b) => b.count - a.count);
}
function broadcastPublicRooms() {
  const list = publicRoomsList();
  for (const u of users.values()) if (u.ws) send(u.ws, { t: 'public-rooms', rooms: list });
}
function broadcastRoom(room) {
  for (const m of room.members.values()) {
    sendToUser(m.userId, { t: 'room-state', room: roomView(room, m.userId) });
  }
}
function notifyFriendsPresence(user) {
  const set = friendships.get(user.userId);
  if (!set) return;
  for (const fid of set) sendToUser(fid, { t: 'friend-presence', friend: friendView(user) });
}
function friendsList(userId) {
  const set = friendships.get(userId) || new Set();
  return [...set].map(id => users.get(id)).filter(Boolean).map(friendView);
}

function leaveRoom(user, reason) {
  const code = user.roomCode;
  if (!code) return;
  user.roomCode = null;
  const room = rooms.get(code);
  if (!room) return;
  room.members.delete(user.userId);
  room.coAdmins.delete(user.userId);
  for (const m of room.members.values()) {
    sendToUser(m.userId, { t: 'peer-left', userId: user.userId, reason: reason || 'left' });
  }
  if (room.members.size === 0) {
    // Sala vazia: guarda por um tempo pra quem caiu poder voltar; depois apaga.
    room.emptySince = now();
    room.emptyTimer = setTimeout(() => {
      if (rooms.get(code) === room && room.members.size === 0) {
        ludoDestroy(room);
        rooms.delete(code);
        broadcastPublicRooms();
      }
    }, EMPTY_ROOM_GRACE_MS);
    if (room.emptyTimer.unref) room.emptyTimer.unref();
  } else if (room.adminId === user.userId) {
    // Admin saiu: passa o cargo pro membro mais antigo.
    const next = [...room.members.values()].sort((a, b) => a.joinedAt - b.joinedAt)[0];
    room.adminId = next.userId;
    room.coAdmins.delete(next.userId);
    sendToUser(next.userId, { t: 'you-are-admin', code });
  }
  broadcastRoom(room);
  broadcastPublicRooms();
  notifyFriendsPresence(user);
  ludoOnLeave(room, user.userId);
}

function joinRoom(user, room) {
  if (room.emptyTimer) { clearTimeout(room.emptyTimer); room.emptyTimer = null; }
  room.emptySince = null;
  if (user.roomCode && user.roomCode !== room.code) leaveRoom(user, 'switched');
  const existing = room.members.get(user.userId);
  if (!existing) {
    room.members.set(user.userId, {
      userId: user.userId, name: user.name, muted: false, adminMuted: false, camera: false, joinedAt: now(),
    });
  }
  user.roomCode = room.code;
  send(user.ws, { t: 'room-joined', room: roomView(room, user.userId) });
  for (const m of room.members.values()) {
    if (m.userId !== user.userId) {
      sendToUser(m.userId, { t: 'peer-joined', userId: user.userId, name: user.name });
    }
  }
  broadcastRoom(room);
  broadcastPublicRooms();
  notifyFriendsPresence(user);
  ludoOnJoin(room, user);
}

function recordInvite(userId, invite) {
  const list = inviteHistory.get(userId) || [];
  list.unshift(invite);
  inviteHistory.set(userId, list.slice(0, MAX_INVITE_HISTORY));
}

// ---------- jogo sincronizado na sala (THS PARTY) ----------
// Retransmissão pura: não grava histórico nem aparece no chat.
function validGameData(data) {
  if (!data || typeof data !== 'object' || Array.isArray(data)) return false;
  if (typeof data.kind !== 'string' || data.kind.length < 1 || data.kind.length > 40) return false;
  try { return Buffer.byteLength(JSON.stringify(data), 'utf8') <= MAX_GAME_DATA_BYTES; }
  catch (_) { return false; }
}
function gameRateLimited(user) {
  const t = now();
  if (!Array.isArray(user.gameTimes)) user.gameTimes = [];
  user.gameTimes = user.gameTimes.filter(x => t - x < GAME_RATE_WINDOW_MS);
  if (user.gameTimes.length >= GAME_RATE_LIMIT) return true;
  user.gameTimes.push(t);
  return false;
}

// ---------- THS LUDO autoritativo ----------
// Protocolo (cliente v1.4.0):
//   cliente -> {t:'ludo', action:'start', players:[{userId|null,name,charId,
//               color,type:'online'|'bot',team}], teamMode}
//              {t:'ludo', action:'roll'} | {t:'ludo', action:'move', piece}
//              {t:'ludo', action:'sync'} | {t:'ludo', action:'abandon'}
//   servidor -> {t:'ludo', kind:'state', state, event, seq}  (sala toda)
//               {t:'ludo', kind:'rejected', action, reason} (só o remetente)
// room.ludo = {state, seq, timer, timerKey, discSince:{userId:ts}}; o seq é
// crescente e não reinicia entre partidas da mesma sala (cliente descarta
// estado velho comparando seq).
function ludoRateLimited(user) {
  const t = now();
  if (!Array.isArray(user.ludoTimes)) user.ludoTimes = [];
  user.ludoTimes = user.ludoTimes.filter(x => t - x < LUDO_RATE_WINDOW_MS);
  if (user.ludoTimes.length >= LUDO_RATE_LIMIT) return true;
  user.ludoTimes.push(t);
  return false;
}
function ludoReject(user, action, reason) {
  send(user.ws, { t: 'ludo', kind: 'rejected', action: action || null, reason });
}
function ludoBroadcast(room, event) {
  const L = room.ludo;
  if (!L) return;
  L.seq += 1;
  room.ludoSeq = L.seq;
  const msg = { t: 'ludo', kind: 'state', state: L.state, event: event || null, seq: L.seq };
  for (const m of room.members.values()) sendToUser(m.userId, msg);
}
function ludoSendState(user, room) {
  const L = room.ludo;
  if (!L) return;
  send(user.ws, { t: 'ludo', kind: 'state', state: L.state, event: null, seq: L.seq });
}
function ludoClearTimers(room) {
  const L = room.ludo;
  if (L && L.timer) { clearTimeout(L.timer); L.timer = null; L.timerKey = null; }
}
function ludoDestroy(room) {
  ludoClearTimers(room);
  room.ludo = null;
}
// Quem o servidor controla agora: bot, abandonado ou desconectado além da graça.
function ludoServerControls(room, p) {
  if (!p) return false;
  if (p.type === 'bot' || p.abandoned) return true;
  if (p.disconnected) {
    const since = room.ludo.discSince[p.userId];
    return since == null || now() - since >= LUDO_DISCONNECT_GRACE_MS;
  }
  return false;
}
// Agenda a próxima jogada automática (bot/desconectado/abandonado) ou o
// timeout de ociosidade do humano da vez. A chave identifica o ponto de
// decisão: broadcasts que não mudam turno/fase (sync, outro jogador caiu)
// não reiniciam o relógio de quem está decidindo.
function ludoSchedule(room) {
  const L = room.ludo;
  if (!L || L.state.phase === 'over') { ludoClearTimers(room); return; }
  const st = L.state;
  const p = st.players[st.turn];
  const controlled = ludoServerControls(room, p);
  const waitingGrace = !controlled && !!p.disconnected;
  const key = [st.turn, st.phase, st.dice, st.moveCount, controlled ? 'srv' : waitingGrace ? 'grace' : 'human'].join('|');
  if (L.timer && L.timerKey === key) return;
  ludoClearTimers(room);
  let delay, mode;
  if (controlled) {
    delay = st.phase === 'roll' ? LUDO_BOT_ROLL_MS : LUDO_BOT_MOVE_MS;
    mode = 'bot';
  } else if (waitingGrace) {
    const since = L.discSince[p.userId] || now();
    delay = Math.max(0, LUDO_DISCONNECT_GRACE_MS - (now() - since));
    mode = 'bot'; // ao expirar a graça, o servidor assume
  } else {
    delay = LUDO_IDLE_MS;
    mode = 'idle';
  }
  L.timerKey = key;
  L.timer = setTimeout(() => {
    L.timer = null; L.timerKey = null;
    ludoAutoPlay(room, L, mode);
  }, delay);
  if (L.timer.unref) L.timer.unref();
}
function ludoAutoPlay(room, L, mode) {
  if (rooms.get(room.code) !== room || room.ludo !== L) return; // sala/partida trocou
  const st = L.state;
  if (st.phase === 'over') return;
  const p = st.players[st.turn];
  if (mode !== 'idle' && !ludoServerControls(room, p)) {
    ludoSchedule(room); // voltou antes da graça acabar: devolve o controle
    return;
  }
  let ev;
  if (st.phase === 'roll') {
    ev = LudoEngine.roll(st);
  } else {
    const piece = LudoEngine.botChoose(st);
    if (piece < 0) { ludoSchedule(room); return; }
    ev = LudoEngine.applyMove(st, piece);
  }
  if (!ev || ev.type === 'invalid') { ludoSchedule(room); return; }
  if (mode === 'idle') ev.timeout = true;
  ludoBroadcast(room, ev);
  ludoSchedule(room);
}
// Jogador da partida saiu/caiu: marca desconectado sem apagar a partida.
function ludoOnLeave(room, userId) {
  const L = room.ludo;
  if (!L) return;
  const p = L.state.players.find(x => x.userId === userId);
  if (!p || p.disconnected) { ludoSchedule(room); return; }
  p.disconnected = true;
  L.discSince[userId] = now();
  ludoBroadcast(room, null);
  ludoSchedule(room);
}
// Alguém entrou na sala com partida rolando: se é jogador que tinha caído,
// volta a controlar as próprias peças; em todo caso recebe o estado atual.
function ludoOnJoin(room, user) {
  const L = room.ludo;
  if (!L) return;
  const p = L.state.players.find(x => x.userId === user.userId);
  if (p && p.disconnected && !p.abandoned) {
    p.disconnected = false;
    delete L.discSince[user.userId];
    ludoBroadcast(room, null); // inclui quem voltou
  } else {
    if (p && p.disconnected) { // abandonado que voltou: conectado, mas segue bot
      p.disconnected = false;
      delete L.discSince[user.userId];
      ludoBroadcast(room, null);
    } else {
      ludoSendState(user, room);
    }
  }
  ludoSchedule(room);
}
function ludoStart(user, room, msg) {
  if (room.adminId !== user.userId) return ludoReject(user, 'start', 'not-owner');
  const players = msg.players;
  const teamMode = !!msg.teamMode;
  if (!Array.isArray(players) || players.length < 2 || players.length > 4) {
    return ludoReject(user, 'start', 'invalid-players');
  }
  if (teamMode && players.length !== 4) return ludoReject(user, 'start', 'team-mode-needs-4');
  const colors = new Set();
  const onlineIds = new Set();
  const cleanPlayers = [];
  for (const raw of players) {
    if (!raw || typeof raw !== 'object') return ludoReject(user, 'start', 'invalid-players');
    const color = clean(raw.color, 12);
    if (!LUDO_COLORS.includes(color)) return ludoReject(user, 'start', 'invalid-color');
    if (colors.has(color)) return ludoReject(user, 'start', 'duplicate-color');
    colors.add(color);
    const charId = parseInt(raw.charId, 10);
    if (!Number.isInteger(charId) || charId < 1 || charId > 32) {
      return ludoReject(user, 'start', 'invalid-char');
    }
    const type = raw.type === 'bot' ? 'bot' : raw.type === 'online' ? 'online' : null;
    if (!type) return ludoReject(user, 'start', 'invalid-type');
    let userId = null;
    if (type === 'online') {
      userId = clean(raw.userId, 64);
      if (!userId || !room.members.has(userId)) {
        return ludoReject(user, 'start', 'player-not-in-room');
      }
      if (onlineIds.has(userId)) return ludoReject(user, 'start', 'duplicate-player');
      onlineIds.add(userId);
    }
    cleanPlayers.push({
      userId,
      name: clean(raw.name, 24) || (type === 'bot' ? 'Computador' : 'Jogador'),
      charId, color, type,
      team: teamMode ? raw.team : null,
    });
  }
  if (teamMode) {
    // Duas equipes de dois (team pode ser 0/1 ou nome; o motor só compara).
    const counts = new Map();
    for (const p of cleanPlayers) {
      if (p.team === undefined || p.team === null || (typeof p.team !== 'number' && typeof p.team !== 'string')) {
        return ludoReject(user, 'start', 'invalid-team');
      }
      counts.set(String(p.team), (counts.get(String(p.team)) || 0) + 1);
    }
    if (counts.size !== 2 || [...counts.values()].some(c => c !== 2)) {
      return ludoReject(user, 'start', 'invalid-team');
    }
  }
  ludoClearTimers(room);
  const state = LudoEngine.createGame(cleanPlayers);
  state.teamMode = teamMode;
  for (const p of state.players) { p.abandoned = false; p.disconnected = false; }
  room.ludo = { state, seq: room.ludoSeq || 0, timer: null, timerKey: null, discSince: {} };
  ludoBroadcast(room, null);
  ludoSchedule(room);
}
function handleLudo(user, msg) {
  const action = clean(msg.action, 24);
  if (ludoRateLimited(user)) return ludoReject(user, action, 'rate-limited');
  const room = rooms.get(user.roomCode || '');
  if (!room) return ludoReject(user, action, 'not-in-room');
  if (action === 'start') return ludoStart(user, room, msg);
  const L = room.ludo;
  if (!L) return ludoReject(user, action, 'no-game');
  const st = L.state;
  if (action === 'sync') return ludoSendState(user, room);
  if (action === 'abandon') {
    const p = st.players.find(x => x.userId === user.userId);
    if (!p) return ludoReject(user, action, 'not-a-player');
    p.abandoned = true;
    p.disconnected = true;
    L.discSince[user.userId] = now();
    ludoBroadcast(room, null);
    ludoSchedule(room);
    return;
  }
  if (action === 'roll' || action === 'move') {
    if (st.phase === 'over') return ludoReject(user, action, 'game-over');
    const p = st.players[st.turn];
    if (!p || p.userId !== user.userId) return ludoReject(user, action, 'not-your-turn');
    if (p.abandoned) return ludoReject(user, action, 'abandoned');
    let ev;
    if (action === 'roll') {
      if (st.phase !== 'roll') return ludoReject(user, action, 'wrong-phase');
      ev = LudoEngine.roll(st); // dado gerado no servidor
    } else {
      if (st.phase !== 'move') return ludoReject(user, action, 'wrong-phase');
      const piece = msg.piece;
      if (!Number.isInteger(piece) || piece < 0 || piece > 3 ||
          !LudoEngine.legalMoves(st, st.dice).includes(piece)) {
        return ludoReject(user, action, 'illegal-move');
      }
      ev = LudoEngine.applyMove(st, piece);
    }
    if (!ev || ev.type === 'invalid') return ludoReject(user, action, 'illegal-move');
    ludoBroadcast(room, ev);
    ludoSchedule(room);
    return;
  }
  return ludoReject(user, action, 'unknown-action');
}

// ---------- mensagens ----------
function handle(user, msg) {
  const ws = user.ws;
  switch (msg.t) {
    case 'ping':
      send(ws, { t: 'pong', ts: msg.ts || null });
      return;

    case 'update-profile': {
      user.name = clean(msg.name, 24) || user.name;
      if (typeof msg.avatar === 'string' && msg.avatar.length < 120_000) user.avatar = msg.avatar;
      if (msg.avatar === null) user.avatar = null;
      send(ws, { t: 'profile-updated', you: publicUser(user) });
      const room = rooms.get(user.roomCode || '');
      if (room) broadcastRoom(room);
      notifyFriendsPresence(user);
      return;
    }

    case 'create-room': {
      const name = clean(msg.name, 40) || ('Sala de ' + user.name);
      const limit = Math.max(2, Math.min(MAX_ROOM_LIMIT, parseInt(msg.limit, 10) || 4));
      let code = makeCode(6);
      while (rooms.has(code)) code = makeCode(6);
      const room = {
        code, name, limit,
        isPublic: !!msg.isPublic,
        adminId: user.userId,
        members: new Map(), banned: new Set(), coAdmins: new Set(), chat: [],
        createdAt: now(), emptySince: null, emptyTimer: null,
        ludo: null, ludoSeq: 0,
      };
      rooms.set(code, room);
      joinRoom(user, room);
      return;
    }

    case 'join-room': {
      const code = clean(msg.code, 12).toUpperCase();
      const room = rooms.get(code);
      if (!room) return err(ws, 'room-not-found', 'Sala não encontrada. Confira o código.');
      if (room.banned.has(user.userId)) return err(ws, 'banned', 'Você foi bloqueado desta sala.');
      if (!room.members.has(user.userId) && room.members.size >= room.limit) {
        return err(ws, 'room-full', 'Sala cheia (' + room.limit + '/' + room.limit + ').');
      }
      joinRoom(user, room);
      return;
    }

    case 'leave-room':
      leaveRoom(user, 'left');
      send(ws, { t: 'room-left' });
      return;

    case 'list-public-rooms':
      send(ws, { t: 'public-rooms', rooms: publicRoomsList() });
      return;

    case 'room-chat': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      const text = clean(msg.text, 500);
      if (!text) return;
      const entry = { id: makeCode(8), userId: user.userId, name: user.name, text, ts: now() };
      room.chat.push(entry);
      if (room.chat.length > MAX_CHAT_HISTORY) room.chat.splice(0, room.chat.length - MAX_CHAT_HISTORY);
      for (const m of room.members.values()) sendToUser(m.userId, { t: 'room-chat', message: entry });
      return;
    }

    case 'voice-state': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return;
      const member = room.members.get(user.userId);
      if (!member) return;
      const muted = !!msg.muted || member.adminMuted;
      let changed = false;
      if (member.muted !== muted) {
        member.muted = muted;
        changed = true;
      }
      // camera é opcional: cliente antigo (FF) não manda e não reseta.
      if (typeof msg.camera === 'boolean' && !!member.camera !== msg.camera) {
        member.camera = msg.camera;
        changed = true;
      }
      if (changed) broadcastRoom(room);
      return;
    }

    case 'game': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      if (gameRateLimited(user)) return; // acima do limite: descarta em silêncio
      if (!validGameData(msg.data)) return err(ws, 'invalid-game', 'Mensagem de jogo inválida.');
      for (const m of room.members.values()) {
        if (m.userId !== user.userId) {
          sendToUser(m.userId, { t: 'game', from: user.userId, name: user.name, data: msg.data });
        }
      }
      return;
    }

    case 'game-to': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      const to = clean(msg.to, 64);
      if (!room.members.has(to)) return err(ws, 'peer-not-in-room', 'Participante não está na sala.');
      if (gameRateLimited(user)) return; // acima do limite: descarta em silêncio
      if (!validGameData(msg.data)) return err(ws, 'invalid-game', 'Mensagem de jogo inválida.');
      sendToUser(to, { t: 'game', from: user.userId, name: user.name, data: msg.data, direct: true });
      return;
    }

    case 'ludo':
      handleLudo(user, msg);
      return;

    case 'signal': {
      // Sinalização WebRTC: só dentro da mesma sala.
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      const to = clean(msg.to, 64);
      if (!room.members.has(to)) return err(ws, 'peer-not-in-room', 'Participante não está na sala.');
      sendToUser(to, { t: 'signal', from: user.userId, data: msg.data });
      return;
    }

    // ----- amigos -----
    case 'add-friend': {
      const code = clean(msg.code, 12).toUpperCase();
      if (code === user.friendCode) return err(ws, 'self-friend', 'Esse é o seu próprio código.');
      const fid = codeIndex.get(code);
      const friend = fid ? users.get(fid) : null;
      if (!friend) {
        return err(ws, 'friend-not-found',
          'Código não encontrado. Peça pro seu amigo abrir o app uma vez e confira o código.');
      }
      if (!friendships.has(user.userId)) friendships.set(user.userId, new Set());
      if (!friendships.has(friend.userId)) friendships.set(friend.userId, new Set());
      friendships.get(user.userId).add(friend.userId);
      friendships.get(friend.userId).add(user.userId);
      send(ws, { t: 'friends', friends: friendsList(user.userId) });
      sendToUser(friend.userId, { t: 'friend-added', friend: friendView(user) });
      sendToUser(friend.userId, { t: 'friends', friends: friendsList(friend.userId) });
      return;
    }

    case 'remove-friend': {
      const fid = clean(msg.userId, 64);
      if (friendships.has(user.userId)) friendships.get(user.userId).delete(fid);
      if (friendships.has(fid)) friendships.get(fid).delete(user.userId);
      send(ws, { t: 'friends', friends: friendsList(user.userId) });
      sendToUser(fid, { t: 'friends', friends: friendsList(fid) });
      return;
    }

    case 'sync-friends': {
      // O cliente guarda os amigos localmente; ao reconectar, reata as
      // amizades conhecidas (o servidor pode ter reiniciado).
      const ids = Array.isArray(msg.friendIds) ? msg.friendIds.slice(0, 200) : [];
      if (!friendships.has(user.userId)) friendships.set(user.userId, new Set());
      for (const raw of ids) {
        const fid = clean(raw, 64);
        if (!fid || fid === user.userId || !users.has(fid)) continue;
        friendships.get(user.userId).add(fid);
        if (!friendships.has(fid)) friendships.set(fid, new Set());
        friendships.get(fid).add(user.userId);
      }
      send(ws, { t: 'friends', friends: friendsList(user.userId) });
      return;
    }

    case 'dm': {
      const to = clean(msg.to, 64);
      const text = clean(msg.text, 500);
      if (!text) return;
      const set = friendships.get(user.userId) || new Set();
      if (!set.has(to)) return err(ws, 'not-friend', 'Vocês não são amigos no app.');
      const target = users.get(to);
      if (!target || !target.ws) return err(ws, 'friend-offline', 'Amigo offline agora. Tente quando ele estiver online.');
      const entry = { id: makeCode(8), from: user.userId, to, name: user.name, text, ts: now() };
      sendToUser(to, { t: 'dm', message: entry });
      send(ws, { t: 'dm-sent', message: entry });
      return;
    }

    case 'invite': {
      const to = clean(msg.to, 64);
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Entre numa sala antes de convidar.');
      if (room.adminId !== user.userId && !room.coAdmins.has(user.userId)) {
        return err(ws, 'invite-not-allowed', 'Só o dono e o admin podem convidar amigos pra esta sala.');
      }
      const target = users.get(to);
      if (!target) return err(ws, 'friend-not-found', 'Amigo não encontrado.');
      if (room.members.has(to)) return err(ws, 'already-in-room', 'Ele já está na sala.');
      const invite = {
        id: makeCode(10), from: user.userId, fromName: user.name,
        to, toName: target.name, roomCode: room.code, roomName: room.name,
        ts: now(), status: target.ws ? 'sent' : 'offline',
      };
      recordInvite(user.userId, invite);
      recordInvite(to, invite);
      if (target.ws) sendToUser(to, { t: 'invite', invite });
      send(ws, {
        t: 'invite-sent', invite,
        message: target.ws ? 'Convite enviado para ' + target.name + '.'
                           : target.name + ' está offline; o convite ficou no histórico.',
      });
      return;
    }

    case 'invite-response': {
      const from = clean(msg.from, 64);
      const accepted = !!msg.accepted;
      const roomCode = clean(msg.roomCode, 12).toUpperCase();
      for (const uid of [user.userId, from]) {
        const list = inviteHistory.get(uid) || [];
        const inv = list.find(i => i.to === user.userId && i.from === from && i.roomCode === roomCode && i.status === 'sent');
        if (inv) inv.status = accepted ? 'accepted' : 'declined';
      }
      sendToUser(from, {
        t: 'invite-response', from: user.userId, fromName: user.name,
        accepted, roomCode,
      });
      send(ws, { t: 'invite-history', invites: inviteHistory.get(user.userId) || [] });
      return;
    }

    case 'invite-history':
      send(ws, { t: 'invite-history', invites: inviteHistory.get(user.userId) || [] });
      return;

    // ----- administrador -----
    case 'admin': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      const isOwner = room.adminId === user.userId;
      const isCoAdmin = room.coAdmins.has(user.userId);
      if (!isOwner) {
        // Admin (co-admin) só pode convidar amigos; expulsar, silenciar,
        // bloquear, configurar, encerrar e promover são só do dono.
        return err(ws, isCoAdmin ? 'not-owner' : 'not-admin',
          isCoAdmin ? 'Admin só pode convidar amigos. Isso é só do dono da sala.'
                    : 'Só o dono da sala pode fazer isso.');
      }
      const action = clean(msg.action, 24);
      const targetId = clean(msg.targetId, 64);
      const target = users.get(targetId);

      if (action === 'promote' || action === 'demote') {
        if (targetId === room.adminId) return err(ws, 'invalid', 'O dono da sala já é o administrador principal.');
        if (!room.members.has(targetId)) return err(ws, 'not-member', 'Participante não está na sala.');
        const promoted = action === 'promote';
        if (promoted) room.coAdmins.add(targetId); else room.coAdmins.delete(targetId);
        const targetName = target ? target.name : 'Participante';
        for (const m of room.members.values()) {
          sendToUser(m.userId, { t: 'coadmin-changed', userId: targetId, name: targetName, promoted, code: room.code });
        }
        broadcastRoom(room);
        return;
      }

      if (action === 'kick' || action === 'ban') {
        if (targetId === user.userId) return err(ws, 'invalid', 'Você não pode se expulsar.');
        if (!room.members.has(targetId)) return err(ws, 'not-member', 'Participante não está na sala.');
        if (action === 'ban') room.banned.add(targetId);
        room.coAdmins.delete(targetId);
        if (target) {
          sendToUser(targetId, {
            t: 'kicked', code: room.code, banned: action === 'ban',
            message: action === 'ban' ? 'Você foi bloqueado desta sala pelo administrador.'
                                      : 'Você foi removido da sala pelo administrador.',
          });
          leaveRoom(target, action === 'ban' ? 'banned' : 'kicked');
        } else {
          room.members.delete(targetId);
          broadcastRoom(room); broadcastPublicRooms();
        }
        return;
      }
      if (action === 'mute' || action === 'unmute') {
        const member = room.members.get(targetId);
        if (!member) return err(ws, 'not-member', 'Participante não está na sala.');
        member.adminMuted = action === 'mute';
        if (member.adminMuted) member.muted = true;
        sendToUser(targetId, { t: 'admin-muted', muted: member.adminMuted, code: room.code });
        broadcastRoom(room);
        return;
      }
      if (action === 'update-room') {
        if (typeof msg.name === 'string' && clean(msg.name, 40)) room.name = clean(msg.name, 40);
        if (msg.limit != null) {
          const limit = Math.max(2, Math.min(MAX_ROOM_LIMIT, parseInt(msg.limit, 10) || room.limit));
          if (limit < room.members.size) {
            return err(ws, 'limit-too-small', 'O limite não pode ser menor que os participantes atuais (' + room.members.size + ').');
          }
          room.limit = limit;
        }
        if (typeof msg.isPublic === 'boolean') room.isPublic = msg.isPublic;
        broadcastRoom(room);
        broadcastPublicRooms();
        return;
      }
      if (action === 'close-room') {
        const members = [...room.members.values()];
        ludoDestroy(room);
        rooms.delete(room.code);
        for (const m of members) {
          const u = users.get(m.userId);
          if (u) { u.roomCode = null; notifyFriendsPresence(u); }
          sendToUser(m.userId, { t: 'room-closed', code: room.code, message: 'O administrador encerrou a sala.' });
        }
        broadcastPublicRooms();
        return;
      }
      return err(ws, 'unknown-action', 'Ação desconhecida.');
    }

    default:
      return err(ws, 'unknown-message', 'Mensagem desconhecida.');
  }
}

// ---------- HTTP + WebSocket ----------
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/api/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      ok: true, app: 'ff-voice-party', version: '1.2.0',
      features: ['camera', 'room-games', 'ludo-authority'],
      online: [...users.values()].filter(u => u.ws).length,
      rooms: rooms.size, ts: now(),
    }));
    return;
  }
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end('<!doctype html><html lang="pt-BR"><head><meta charset="utf-8">' +
      '<title>FF VOICE PARTY — servidor</title></head>' +
      '<body style="background:#050208;color:#e9e4ff;font-family:sans-serif;text-align:center;padding:48px 16px">' +
      '<h1>🎙️ FF VOICE PARTY</h1><p>Servidor de salas e voz online.</p>' +
      '<p>Abra o aplicativo no celular para criar ou entrar numa sala.</p></body></html>');
    return;
  }
  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ ok: false, error: 'not found' }));
});

const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

wss.on('connection', (ws) => {
  let user = null;
  const registerTimer = setTimeout(() => { if (!user) ws.close(4001, 'register timeout'); }, 15_000);
  if (registerTimer.unref) registerTimer.unref();

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!msg || typeof msg.t !== 'string') return;

    if (!user) {
      if (msg.t !== 'register') return err(ws, 'not-registered', 'Registre-se primeiro.');
      const userId = clean(msg.userId, 64);
      const name = clean(msg.name, 24);
      let friendCode = clean(msg.friendCode, 12).toUpperCase();
      if (!userId || !name) return err(ws, 'invalid-register', 'Nome e identificação são obrigatórios.');
      // Código de amigo: mantém o do aparelho se estiver livre ou for dele.
      const owner = codeIndex.get(friendCode);
      if (!friendCode || (owner && owner !== userId)) {
        friendCode = makeCode(6);
        while (codeIndex.has(friendCode)) friendCode = makeCode(6);
      }
      let u = users.get(userId);
      if (!u) {
        u = { userId, name, friendCode, avatar: null, ws: null, roomCode: null, lastSeen: now() };
        users.set(userId, u);
      }
      if (u.ws && u.ws !== ws) { try { u.ws.close(4002, 'replaced'); } catch (_) {} }
      // Se trocou de código, libera o antigo.
      if (u.friendCode && u.friendCode !== friendCode && codeIndex.get(u.friendCode) === userId) {
        codeIndex.delete(u.friendCode);
      }
      u.name = name;
      u.friendCode = friendCode;
      if (typeof msg.avatar === 'string' && msg.avatar.length < 120_000) u.avatar = msg.avatar;
      u.ws = ws;
      u.lastSeen = now();
      codeIndex.set(friendCode, userId);
      user = u;
      clearTimeout(registerTimer);
      send(ws, {
        t: 'registered',
        you: publicUser(u),
        friends: friendsList(userId),
        publicRooms: publicRoomsList(),
        invites: inviteHistory.get(userId) || [],
        roomCode: u.roomCode,
      });
      notifyFriendsPresence(u);
      return;
    }
    user.lastSeen = now();
    try { handle(user, msg); } catch (e) {
      console.error('handle error', msg.t, e);
      err(ws, 'server-error', 'Erro interno do servidor.');
    }
  });

  ws.on('close', () => {
    clearTimeout(registerTimer);
    if (user && user.ws === ws) {
      user.ws = null;
      user.lastSeen = now();
      if (user.roomCode) leaveRoom(user, 'disconnected');
      notifyFriendsPresence(user);
    }
  });
  ws.on('error', () => { /* close cuida da limpeza */ });
});

// Heartbeat: derruba conexões mortas (celular sem rede etc.).
const heartbeat = setInterval(() => {
  for (const client of wss.clients) {
    if (client.isAlive === false) { client.terminate(); continue; }
    client.isAlive = false;
    try { client.ping(); } catch (_) {}
  }
}, 30_000);
if (heartbeat.unref) heartbeat.unref();
wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
});

server.listen(PORT, () => {
  console.log('FF VOICE PARTY servidor ouvindo na porta ' + PORT);
});
