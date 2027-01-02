// FF VOICE PARTY — servidor de sinalização, salas, amigos e chat.
// Node + ws. Estado 100% em memória (zera ao reiniciar o servidor):
// usuários conhecidos, salas, presença, convites. A voz em si é WebRTC
// ponto a ponto entre os aparelhos; aqui só passa sinalização e texto.
// Também hospeda a autoridade do THS LUDO (mensagens {t:'ludo'}): o servidor
// valida turno/peça, gera o dado e joga por bots/desconectados/abandonados.
// O relay 'game'/'game-to' (THS Party e Ludo antigo) segue intocado.
//
// v1.6.0 (THEUS PARTY, retrocompatível): reset escopado do Watch Party
// (watch-admin action 'reset-watch-party', só com a chave do criador +
// confirmação exata; apaga transacionalmente só as 6 tabelas watch_* e o
// estado Watch em memória, sem derrubar salas/usuários de FF Voice, THS
// Party e THS LUDO) e Google direto no Admin: sem criador reivindicado, o
// Google + chave do Admin reivindica na hora, sem senha obrigatória (senha
// pode ser criada depois pelo claim, mantendo o e-mail amarrado).
// v1.5.0 (THEUS PARTY, retrocompatível): lista pública só com membro
// visível E conectado, sala vazia some da lista na hora e é apagada após
// graça curta de reconexão (20s), sala com descrição/ícone, "digitando"
// de verdade no chat, seguir/curtir perfil persistentes no Postgres e bio.
// v1.3.0 (THS WATCH PARTY, retrocompatível — FF Voice Party, THS Party e
// THS LUDO seguem iguais): conta com e-mail/@ único/senha/recuperação,
// pedidos de amizade com aceitar/recusar, selo verificado, CRIADOR com
// painel Admin (ver salas públicas/privadas e o que assistem, entrar
// invisível, fechar sala, expulsar, banir/desbanir, verificado, aviso
// geral) e título do vídeo nas salas públicas. Contas e estado do criador
// moram no Postgres permanente (DATABASE_URL); sem banco, contas ficam
// DESLIGADAS com erro claro (nada de conta temporária fingindo permanente)
// e o resto (salas/voz/chat/jogos) continua funcionando em memória.
'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const LudoEngine = require('./ludo-engine');

const PORT = process.env.PORT || 8080;
const SERVER_VERSION = '1.6.0';
// Reset escopado do Watch Party (v1.6.0): confirmação exata anti-acidente,
// além da chave do criador. Só estas tabelas são apagadas — FF Voice, THS
// Party e THS LUDO vivem em memória/protocolo e não têm tabela aqui.
const WATCH_RESET_CONFIRM = 'APAGAR-WATCH-PARTY';
const WATCH_TABLES = [
  'watch_accounts', 'watch_sessions', 'watch_friendships',
  'watch_follows', 'watch_profile_likes', 'watch_admin_state',
];
// Reivindicação do CRIADOR: só o app Admin (que só o criador tem) carrega o
// segredo; aqui fica só o SHA-256 dele. A senha do criador ele cria dentro
// do Admin e nunca passa pelo chat nem fica em código.
const GOOGLE_CLIENT_ID = process.env.GOOGLE_CLIENT_ID || '';
const GOOGLE_CLIENT_SECRET = process.env.GOOGLE_CLIENT_SECRET || '';
const GOOGLE_REDIRECT_URI = process.env.GOOGLE_REDIRECT_URI ||
  'https://ff-voice-party.onrender.com/api/auth/google/callback';
const GOOGLE_AUTH_URL = process.env.GOOGLE_AUTH_URL || 'https://accounts.google.com/o/oauth2/v2/auth';
const GOOGLE_TOKEN_URL = process.env.GOOGLE_TOKEN_URL || 'https://oauth2.googleapis.com/token';
const GOOGLE_TOKENINFO_URL = process.env.GOOGLE_TOKENINFO_URL || 'https://oauth2.googleapis.com/tokeninfo';
const googleConfigured = () => !!(GOOGLE_CLIENT_ID && GOOGLE_CLIENT_SECRET);
const CREATOR_CLAIM_HASH = process.env.CREATOR_CLAIM_HASH ||
  '949050a9ea415dd5166353dc2ebed09b3d4d2a273ab6e382d971534150d44d13';
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // sem 0/O/1/I/L
const MAX_ROOM_LIMIT = 8;
// Tempo pra reconectar numa sala que esvaziou. Curto de propósito: a sala
// vazia já sai da lista pública na hora; a graça é só pra quem caiu voltar
// pelo código. Env só pra teste local acelerar (produção usa o padrão).
const EMPTY_ROOM_GRACE_MS = envMs('EMPTY_ROOM_GRACE_MS', 20_000);
const ROOM_ICONS = ['cinema', 'jogo', 'musica', 'coroa', 'futebol'];
const TYPING_RATE_MS = 800; // no máx. 1 repasse de "digitando" por usuário nesta janela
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

// ---------- banco permanente (contas) ----------
let dbPool = null;
let dbReady = false;
if (process.env.DATABASE_URL) {
  try {
    const { Pool } = require(process.env.WATCH_DB_MODULE || 'pg');
    const url = process.env.DATABASE_URL;
    dbPool = new Pool({
      connectionString: url,
      max: 5,
      ssl: /neon\.tech|sslmode=require/.test(url) ? { rejectUnauthorized: false } : undefined,
    });
    dbPool.on('error', e => console.error('db pool error', e.message));
  } catch (e) {
    console.error('DATABASE_URL presente mas o driver pg não carregou:', e.message);
    dbPool = null;
  }
}
const accountsEnabled = () => !!(dbPool && dbReady);
async function dbQuery(text, params) {
  if (!dbPool) throw new Error('sem banco');
  return dbPool.query(text, params);
}
async function initDb() {
  if (!dbPool) { console.log('Sem DATABASE_URL: contas desligadas, salas em memória.'); return; }
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_accounts (
    id text PRIMARY KEY, name text NOT NULL, handle text UNIQUE NOT NULL,
    email text UNIQUE NOT NULL, pass_hash text NOT NULL, salt text NOT NULL,
    recovery_hash text NOT NULL, verified boolean NOT NULL DEFAULT false,
    is_creator boolean NOT NULL DEFAULT false, emoji text, color text,
    friend_code text UNIQUE NOT NULL, created_at bigint NOT NULL)`);
  await dbQuery(`ALTER TABLE watch_accounts ADD COLUMN IF NOT EXISTS google_sub text`);
  await dbQuery(`ALTER TABLE watch_accounts ADD COLUMN IF NOT EXISTS bio text`);
  // Seguir/curtir perfil (v1.5.0): chave de identidade é 'acc:<accountId>'
  // pra quem tem conta e 'usr:<userId>' pra convidado — sem colidir.
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_follows (
    follower text NOT NULL, target text NOT NULL, PRIMARY KEY (follower, target))`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_profile_likes (
    liker text NOT NULL, target text NOT NULL, PRIMARY KEY (liker, target))`);
  await dbQuery(`CREATE UNIQUE INDEX IF NOT EXISTS watch_accounts_google_sub_idx
    ON watch_accounts(google_sub) WHERE google_sub IS NOT NULL`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_sessions (
    token_hash text PRIMARY KEY, account_id text NOT NULL, created_at bigint NOT NULL)`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_friendships (
    a text NOT NULL, b text NOT NULL, PRIMARY KEY (a, b))`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_admin_state (
    key text PRIMARY KEY, value jsonb NOT NULL)`);
  dbReady = true;
  console.log('Banco permanente ligado: contas ativas.');
  await loadAdminState();
}
function scryptHash(password, salt) {
  return crypto.scryptSync(String(password), String(salt), 64).toString('hex');
}
function safeEqualHex(a, b) {
  try {
    const ba = Buffer.from(String(a), 'hex'), bb = Buffer.from(String(b), 'hex');
    return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
  } catch (_) { return false; }
}
const sha256 = v => crypto.createHash('sha256').update(String(v)).digest('hex');
function makeRecoveryCode() {
  return makeCode(4) + '-' + makeCode(4);
}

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
/** THS WATCH PARTY: selo verificado, ban global, criador, pedidos de amizade */
const verifiedUsers = new Set();
const globalBans = new Map(); // userId -> {name, ts}
const friendRequests = new Map(); // targetUserId -> [{from,fromName,fromHandle,fromVerified,ts}]
const creatorTokens = new Map(); // token -> {userId, exp}
let creator = null; // {userId,name,passHash,salt,claimedAt,googleEmail}
const googleStates = new Map(); // state -> {admin, exp}
const googlePending = new Map(); // appCode -> {sub,email,name,admin,exp}
let adminSaveTimer = null;
let adminSaveInFlight = null; // Promise do INSERT em andamento, se houver
let adminStateEpoch = 0; // sobe a cada reset: timer velho não grava de novo
let watchResetInProgress = false;
function persistAdminState() {
  // Durante o reset nada grava: o estado está sendo apagado e um INSERT
  // atrasado ressuscitaria criador/selos/bans na tabela limpa.
  if (!accountsEnabled() || watchResetInProgress) return;
  clearTimeout(adminSaveTimer);
  const epoch = adminStateEpoch;
  adminSaveTimer = setTimeout(() => {
    adminSaveTimer = null;
    if (epoch !== adminStateEpoch || watchResetInProgress) return;
    const value = JSON.stringify({
      creator, verified: [...verifiedUsers],
      bans: [...globalBans.entries()].map(([userId, v]) => ({ userId, ...v })),
    });
    const save = (async () => {
      try {
        await dbQuery(
          `INSERT INTO watch_admin_state(key,value) VALUES('state',$1::jsonb)
           ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, [value]);
      } catch (e) { console.error('persistAdminState', e.message); }
      finally { if (adminSaveInFlight === save) adminSaveInFlight = null; }
    })();
    adminSaveInFlight = save;
  }, 300);
}
// Reset escopado do Watch Party (v1.6.0): apaga TODAS as linhas das 6
// tabelas watch_* numa transação só e devolve as contagens por tabela
// (sem nenhum dado pessoal). Se qualquer DELETE falhar, rollback e nada
// muda — nem no banco, nem na memória (quem chama só limpa a memória
// depois do commit).
async function resetWatchPartyDb() {
  const client = await dbPool.connect();
  try {
    await client.query('BEGIN');
    const deleted = {};
    for (const table of WATCH_TABLES) {
      const r = await client.query(`DELETE FROM ${table}`);
      deleted[table] = r.rowCount || 0;
    }
    await client.query('COMMIT');
    return deleted;
  } catch (e) {
    try { await client.query('ROLLBACK'); } catch (_) { /* conexão morta */ }
    throw e;
  } finally {
    client.release();
  }
}
async function loadAdminState() {
  try {
    const r = await dbQuery(`SELECT value FROM watch_admin_state WHERE key='state'`);
    if (!r.rows.length) return;
    const v = typeof r.rows[0].value === 'string' ? JSON.parse(r.rows[0].value) : r.rows[0].value;
    if (v.creator) creator = v.creator;
    for (const id of v.verified || []) verifiedUsers.add(id);
    for (const b of v.bans || []) globalBans.set(b.userId, { name: b.name, ts: b.ts });
    console.log('Estado do criador carregado do banco.');
  } catch (e) { console.error('loadAdminState', e.message); }
}
function isVerifiedUser(u) {
  return !!(u && (u.verified || verifiedUsers.has(u.userId)));
}
function isCreatorUser(u) {
  return !!(u && creator && u.userId === creator.userId &&
    (u.isCreatorAdmin || u.creatorTokenOk || u.isCreatorAccount));
}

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
  return {
    userId: u.userId, name: u.name, friendCode: u.friendCode, avatar: u.avatar || null,
    handle: u.handle || null, verified: isVerifiedUser(u), isCreator: isCreatorUser(u),
    account: !!u.accountId, bio: u.bio || '',
  };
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
    description: room.description || '',
    icon: ROOM_ICONS.includes(room.icon) ? room.icon : 'cinema',
    isPublic: room.isPublic,
    limit: room.limit,
    adminId: room.adminId,
    ownerId: room.adminId,
    createdAt: room.createdAt,
    watching: room.watch || null,
    members: [...room.members.values()]
      .filter(m => !m.invisible || m.userId === forUserId)
      .map(m => {
        const u = users.get(m.userId);
        return {
          userId: m.userId,
          name: u ? u.name : m.name,
          avatar: u ? u.avatar : null,
          friendCode: u ? u.friendCode : null,
          handle: u ? (u.handle || null) : null,
          verified: u ? isVerifiedUser(u) : verifiedUsers.has(m.userId),
          isCreator: u ? isCreatorUser(u) : false,
          invisible: !!m.invisible,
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
// Conectado de verdade: socket aberto agora. Membro com ws morto (celular
// sem rede, ainda esperando o heartbeat) não conta nem aparece no cartão.
function isConnected(userId) {
  const u = users.get(userId);
  return !!(u && u.ws && u.ws.readyState === 1);
}
function visibleCount(room) {
  return [...room.members.values()]
    .filter(m => !m.invisible && isConnected(m.userId)).length;
}
function publicRoomsList(forUserId) {
  return [...rooms.values()]
    .filter(r => r.isPublic && visibleCount(r) > 0)
    .map(r => ({
      code: r.code, name: r.name, limit: r.limit,
      description: r.description || '',
      icon: ROOM_ICONS.includes(r.icon) ? r.icon : 'cinema',
      count: visibleCount(r),
      adminName: (users.get(r.adminId) || {}).name || '—',
      watching: r.watch || null,
      // v1.4.0 (THS WATCH PARTY): miniatura real quando houver (YouTube)
      // e fileira de participantes visíveis pro cartão público.
      // Sem userId/friendCode aqui: só o que o cartão mostra.
      thumbnail: (r.watch && r.watch.thumb) || null,
      members: [...r.members.values()]
        .filter(m => !m.invisible && isConnected(m.userId))
        // Ocultar presença: quem ligou não aparece no cartão pra não-amigos
        // (a contagem continua real; amigos e a própria pessoa veem).
        .filter(m => {
          const u = users.get(m.userId);
          if (!u || !u.prefs || !u.prefs.hidePresence) return true;
          if (m.userId === forUserId) return true;
          const set = friendships.get(forUserId || '');
          return !!(set && set.has(m.userId));
        })
        .sort((a, b) => (b.userId === r.adminId) - (a.userId === r.adminId) || a.joinedAt - b.joinedAt)
        .map(m => {
          const u = users.get(m.userId);
          return {
            name: u ? u.name : m.name,
            avatar: u ? u.avatar : null,
            verified: u ? isVerifiedUser(u) : verifiedUsers.has(m.userId),
            isCreator: u ? isCreatorUser(u) : false,
            isOwner: m.userId === r.adminId,
          };
        }),
    }))
    .sort((a, b) => b.count - a.count);
}
let adminNotifyTimer = null;
function notifyAdmins() {
  const admins = [...users.values()].filter(u => u.ws && u.isCreatorAdmin);
  if (!admins.length) return;
  clearTimeout(adminNotifyTimer);
  adminNotifyTimer = setTimeout(() => {
    const snapshot = buildAdminSnapshot();
    for (const u of users.values()) {
      if (u.ws && u.isCreatorAdmin) send(u.ws, { t: 'watch-admin', action: 'snapshot', ok: true, snapshot });
    }
  }, 400);
}
function broadcastPublicRooms() {
  for (const u of users.values()) if (u.ws) send(u.ws, { t: 'public-rooms', rooms: publicRoomsList(u.userId) });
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
async function persistFriendship(a, b) {
  if (!accountsEnabled()) return;
  const [x, y] = [a, b].sort();
  try {
    await dbQuery('INSERT INTO watch_friendships(a,b) VALUES($1,$2) ON CONFLICT DO NOTHING', [x, y]);
  } catch (e) { console.error('persistFriendship', e.message); }
}
async function removeFriendshipDb(a, b) {
  if (!accountsEnabled()) return;
  const [x, y] = [a, b].sort();
  try { await dbQuery('DELETE FROM watch_friendships WHERE a=$1 AND b=$2', [x, y]); }
  catch (e) { console.error('removeFriendshipDb', e.message); }
}
function makeFriends(a, b) {
  if (!friendships.has(a)) friendships.set(a, new Set());
  if (!friendships.has(b)) friendships.set(b, new Set());
  friendships.get(a).add(b);
  friendships.get(b).add(a);
  persistFriendship(a, b);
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
  const wasInvisible = !!(room.members.get(user.userId) || {}).invisible;
  room.members.delete(user.userId);
  room.coAdmins.delete(user.userId);
  if (!wasInvisible) {
    for (const m of room.members.values()) {
      sendToUser(m.userId, { t: 'peer-left', userId: user.userId, reason: reason || 'left' });
    }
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
    // Admin saiu: passa o cargo pro membro visível mais antigo (o criador
    // invisível não herda a sala sem querer).
    const next = [...room.members.values()].filter(m => !m.invisible)
      .sort((a, b) => a.joinedAt - b.joinedAt)[0];
    if (next) {
      room.adminId = next.userId;
      room.coAdmins.delete(next.userId);
      sendToUser(next.userId, { t: 'you-are-admin', code });
    }
  }
  broadcastRoom(room);
  broadcastPublicRooms();
  notifyFriendsPresence(user);
  notifyAdmins();
  ludoOnLeave(room, user.userId);
}

function joinRoom(user, room, opts) {
  const invisible = !!(opts && opts.invisible);
  if (room.emptyTimer) { clearTimeout(room.emptyTimer); room.emptyTimer = null; }
  room.emptySince = null;
  if (user.roomCode && user.roomCode !== room.code) leaveRoom(user, 'switched');
  const existing = room.members.get(user.userId);
  if (!existing) {
    room.members.set(user.userId, {
      userId: user.userId, name: user.name, muted: false, adminMuted: false,
      camera: false, joinedAt: now(), invisible,
    });
  } else if (opts && typeof opts.invisible === 'boolean') {
    existing.invisible = invisible;
  }
  user.roomCode = room.code;
  send(user.ws, { t: 'room-joined', room: roomView(room, user.userId) });
  if (!invisible) {
    for (const m of room.members.values()) {
      if (m.userId !== user.userId && !m.invisible) {
        sendToUser(m.userId, { t: 'peer-joined', userId: user.userId, name: user.name });
      }
    }
  }
  broadcastRoom(room);
  broadcastPublicRooms();
  notifyFriendsPresence(user);
  notifyAdmins();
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


// ---------- conta com e-mail (THS WATCH PARTY) ----------
// Conta mora no Postgres permanente. Sem banco: erro claro, sem fingir.
function accountYou(row) {
  return {
    userId: row.id, name: row.name, handle: row.handle, email: row.email,
    emoji: row.emoji || '🍿', color: row.color || '#ff2e78',
    friendCode: row.friend_code, verified: !!row.verified, isCreator: !!row.is_creator,
    google: !!row.google_sub, bio: row.bio || '',
  };
}
async function createSession(accountId) {
  const token = crypto.randomBytes(32).toString('hex');
  await dbQuery('INSERT INTO watch_sessions(token_hash,account_id,created_at) VALUES($1,$2,$3)',
    [sha256(token), accountId, now()]);
  return token;
}
function accountError(ws, action, code, message) {
  send(ws, { t: 'account', action, ok: false, code, message });
}
async function handleAccount(user, ws, msg) {
  const action = clean(msg.action, 24);
  if (action === 'status') {
    return send(ws, {
      t: 'account', action, ok: true,
      accountsEnabled: accountsEnabled(),
      storage: accountsEnabled() ? 'postgres' : 'memory',
      googleConfigured: googleConfigured(),
    });
  }
  if (action === 'logout') {
    if (accountsEnabled() && msg.session) {
      try { await dbQuery('DELETE FROM watch_sessions WHERE token_hash=$1', [sha256(msg.session)]); } catch (_) {}
    }
    return send(ws, { t: 'account', action, ok: true });
  }
  if (!accountsEnabled()) {
    return accountError(ws, action, 'accounts-off',
      'Sua conta ainda não foi ligada. Assim que o banco permanente ligar, você cria sua conta aqui — e ela não se perde.');
  }
  try {
    if (action === 'register') {
      const name = clean(msg.name, 24);
      const handle = clean(msg.handle, 20).toLowerCase().replace(/^@/, '');
      const email = clean(msg.email, 120).toLowerCase();
      const password = String(msg.password || '');
      if (!name) return accountError(ws, action, 'invalid-name', 'Digite seu nome.');
      if (!/^[a-z0-9_]{3,20}$/.test(handle)) {
        return accountError(ws, action, 'invalid-handle', 'O @ precisa ter 3 a 20 letras/números, sem espaço. Ex.: matheus_ths');
      }
      if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) {
        return accountError(ws, action, 'invalid-email', 'Digite um e-mail válido.');
      }
      if (password.length < 6) {
        return accountError(ws, action, 'weak-password', 'A senha precisa de pelo menos 6 caracteres.');
      }
      const existing = await dbQuery(
        'SELECT handle,email FROM watch_accounts WHERE handle=$1 OR email=$2', [handle, email]);
      if (existing.rows.length) {
        const row = existing.rows[0];
        if (row.handle === handle) return accountError(ws, action, 'handle-taken', 'Esse @ já é de outra pessoa. Escolhe outro!');
        return accountError(ws, action, 'email-taken', 'Esse e-mail já tem conta. Tenta entrar com ele.');
      }
      let friendCode = makeCode(6);
      for (let i = 0; i < 20; i++) {
        const clash = await dbQuery('SELECT 1 FROM watch_accounts WHERE friend_code=$1', [friendCode]);
        if (!clash.rows.length && !codeIndex.has(friendCode)) break;
        friendCode = makeCode(6);
      }
      const id = 'acc_' + crypto.randomBytes(9).toString('hex');
      const salt = crypto.randomBytes(16).toString('hex');
      const recoveryCode = makeRecoveryCode();
      const emoji = clean(msg.emoji, 8) || '🍿';
      const color = clean(msg.color, 16) || '#ff2e78';
      await dbQuery(
        `INSERT INTO watch_accounts(id,name,handle,email,pass_hash,salt,recovery_hash,
           verified,is_creator,emoji,color,friend_code,created_at)
         VALUES($1,$2,$3,$4,$5,$6,$7,false,false,$8,$9,$10,$11)`,
        [id, name, handle, email, scryptHash(password, salt), salt,
         sha256(recoveryCode.replace('-', '')), emoji, color, friendCode, now()]);
      const session = await createSession(id);
      const row = (await dbQuery('SELECT * FROM watch_accounts WHERE id=$1', [id])).rows[0];
      return send(ws, { t: 'account', action, ok: true, session, you: accountYou(row), recoveryCode });
    }
    if (action === 'login') {
      const email = clean(msg.email, 120).toLowerCase();
      const password = String(msg.password || '');
      const r = await dbQuery('SELECT * FROM watch_accounts WHERE email=$1', [email]);
      if (!r.rows.length) return accountError(ws, action, 'not-found', 'Não achei conta com esse e-mail. Confira ou crie sua conta.');
      const row = r.rows[0];
      if (!safeEqualHex(scryptHash(password, row.salt), row.pass_hash)) {
        return accountError(ws, action, 'wrong-password', 'Senha errada. Tenta de novo ou usa "Esqueci minha senha".');
      }
      const session = await createSession(row.id);
      return send(ws, { t: 'account', action, ok: true, session, you: accountYou(row) });
    }
    if (action === 'recover') {
      const email = clean(msg.email, 120).toLowerCase();
      const code = clean(msg.code, 16).toUpperCase().replace(/[^A-Z0-9]/g, '');
      const newPassword = String(msg.newPassword || '');
      if (newPassword.length < 6) return accountError(ws, action, 'weak-password', 'A nova senha precisa de pelo menos 6 caracteres.');
      const r = await dbQuery('SELECT * FROM watch_accounts WHERE email=$1', [email]);
      if (!r.rows.length) return accountError(ws, action, 'not-found', 'Não achei conta com esse e-mail.');
      const row = r.rows[0];
      if (!safeEqualHex(sha256(code), row.recovery_hash)) {
        return accountError(ws, action, 'wrong-code', 'Código de recuperação errado. Confira o código que você guardou.');
      }
      const salt = crypto.randomBytes(16).toString('hex');
      const recoveryCode = makeRecoveryCode();
      await dbQuery('UPDATE watch_accounts SET pass_hash=$1, salt=$2, recovery_hash=$3 WHERE id=$4',
        [scryptHash(newPassword, salt), salt, sha256(recoveryCode.replace('-', '')), row.id]);
      await dbQuery('DELETE FROM watch_sessions WHERE account_id=$1', [row.id]);
      const session = await createSession(row.id);
      const fresh = (await dbQuery('SELECT * FROM watch_accounts WHERE id=$1', [row.id])).rows[0];
      return send(ws, { t: 'account', action, ok: true, session, you: accountYou(fresh), recoveryCode });
    }
    if (action === 'google') {
      // Código de uso único que voltou do retorno do Google pro app.
      const pending = googlePending.get(clean(msg.code, 100));
      if (!pending || pending.exp < now()) {
        return accountError(ws, action, 'google-expired', 'O retorno do Google expirou. Toca em Entrar com o Google de novo.');
      }
      googlePending.delete(clean(msg.code, 100));
      let r = await dbQuery('SELECT * FROM watch_accounts WHERE google_sub=$1', [pending.sub]);
      if (!r.rows.length) {
        // Mesmo e-mail já tem conta com senha: liga o Google nela (e-mail
        // verificado pelo Google), amigos e selo preservados.
        r = await dbQuery('SELECT * FROM watch_accounts WHERE email=$1', [pending.email]);
        if (r.rows.length) {
          await dbQuery('UPDATE watch_accounts SET google_sub=$1 WHERE id=$2', [pending.sub, r.rows[0].id]);
          r = await dbQuery('SELECT * FROM watch_accounts WHERE id=$1', [r.rows[0].id]);
        }
      }
      if (r.rows.length) {
        const session = await createSession(r.rows[0].id);
        return send(ws, { t: 'account', action, ok: true, session, you: accountYou(r.rows[0]), viaGoogle: true });
      }
      // Primeira vez: pede nome/@ pra terminar de criar a conta.
      const pendingToken = crypto.randomBytes(24).toString('hex');
      googlePending.set(pendingToken, { ...pending, exp: now() + 10 * 60_000, profile: true });
      return send(ws, {
        t: 'account', action, ok: true, needProfile: true, pendingToken,
        email: pending.email, name: pending.name || '',
      });
    }
    if (action === 'google-register') {
      const pending = googlePending.get(clean(msg.pendingToken, 100));
      if (!pending || !pending.profile || pending.exp < now()) {
        return accountError(ws, action, 'google-expired', 'O retorno do Google expirou. Toca em Entrar com o Google de novo.');
      }
      const name = clean(msg.name, 24) || pending.name || 'Jogador';
      const handle = clean(msg.handle, 20).toLowerCase().replace(/^@/, '');
      if (!/^[a-z0-9_]{3,20}$/.test(handle)) {
        return accountError(ws, action, 'invalid-handle', 'O @ precisa ter 3 a 20 letras/números, sem espaço. Ex.: matheus_ths');
      }
      const clash = await dbQuery('SELECT 1 FROM watch_accounts WHERE handle=$1', [handle]);
      if (clash.rows.length) return accountError(ws, action, 'handle-taken', 'Esse @ já é de outra pessoa. Escolhe outro!');
      let friendCode = makeCode(6);
      for (let i = 0; i < 20; i++) {
        const c = await dbQuery('SELECT 1 FROM watch_accounts WHERE friend_code=$1', [friendCode]);
        if (!c.rows.length && !codeIndex.has(friendCode)) break;
        friendCode = makeCode(6);
      }
      const id = 'acc_' + crypto.randomBytes(9).toString('hex');
      const salt = crypto.randomBytes(16).toString('hex');
      const recoveryCode = makeRecoveryCode();
      await dbQuery(
        `INSERT INTO watch_accounts(id,name,handle,email,pass_hash,salt,recovery_hash,
           verified,is_creator,emoji,color,friend_code,created_at,google_sub)
         VALUES($1,$2,$3,$4,$5,$6,$7,false,false,$8,$9,$10,$11,$12)`,
        [id, name, handle, pending.email,
         scryptHash(crypto.randomBytes(24).toString('hex'), salt), salt,
         sha256(recoveryCode.replace('-', '')),
         clean(msg.emoji, 8) || '🍿', clean(msg.color, 16) || '#ff2e78',
         friendCode, now(), pending.sub]);
      googlePending.delete(clean(msg.pendingToken, 100));
      const session = await createSession(id);
      const row = (await dbQuery('SELECT * FROM watch_accounts WHERE id=$1', [id])).rows[0];
      return send(ws, { t: 'account', action, ok: true, session, you: accountYou(row), recoveryCode, viaGoogle: true });
    }
    if (action === 'delete') {
      // Excluir conta de verdade: sessão válida + confirmação digitada no
      // app; conta com senha confirma a senha, conta só-Google confirma
      // pela sessão. CRIADOR não se exclui por aqui (proteção da conta dele).
      const row = await accountFromSession(clean(msg.session, 200));
      if (!row) return accountError(ws, action, 'not-logged', 'Entre na sua conta pra excluir.');
      if (row.is_creator) return accountError(ws, action, 'creator-protected',
        'A conta do CRIADOR não pode ser excluída por aqui.');
      if (clean(msg.confirm, 20).toUpperCase() !== 'EXCLUIR') {
        return accountError(ws, action, 'confirm-needed', 'Digite EXCLUIR pra confirmar.');
      }
      if (!row.google_sub) {
        const password = String(msg.password || '');
        if (!password || !safeEqualHex(scryptHash(password, row.salt), row.pass_hash)) {
          return accountError(ws, action, 'bad-password', 'Senha errada. Conta não excluída.');
        }
      }
      await dbQuery('DELETE FROM watch_sessions WHERE account_id=$1', [row.id]);
      await dbQuery('DELETE FROM watch_friendships WHERE a=$1 OR b=$1', [row.id]);
      // Seguir/curtir da conta somem junto (como seguidor/curtidor e alvo).
      await dbQuery('DELETE FROM watch_follows WHERE follower IN ($1,$2) OR target IN ($1,$2)',
        ['acc:' + row.id, 'usr:' + row.id]);
      await dbQuery('DELETE FROM watch_profile_likes WHERE liker IN ($1,$2) OR target IN ($1,$2)',
        ['acc:' + row.id, 'usr:' + row.id]);
      await dbQuery('DELETE FROM watch_accounts WHERE id=$1', [row.id]);
      verifiedUsers.delete(row.id);
      const fset = friendships.get(row.id);
      if (fset) { for (const fid of fset) { const s = friendships.get(fid); if (s) s.delete(row.id); } friendships.delete(row.id); }
      if (row.friend_code) codeIndex.delete(row.friend_code);
      const u = users.get(row.id);
      if (u) {
        u.accountId = null; u.handle = null; u.verified = false; u.isCreatorAccount = false; u.bio = '';
        if (!u.ws) users.delete(row.id);
      }
      return send(ws, { t: 'account', action, ok: true, deleted: true });
    }
    return accountError(ws, action, 'unknown-action', 'Ação de conta desconhecida.');
  } catch (e) {
    console.error('handleAccount', action, e.message);
    return accountError(ws, action, 'server-error', 'Erro no servidor de contas. Tenta de novo em instantes.');
  }
}
async function accountFromSession(session) {
  if (!accountsEnabled() || !session) return null;
  try {
    const r = await dbQuery(
      `SELECT a.* FROM watch_sessions s JOIN watch_accounts a ON a.id=s.account_id
       WHERE s.token_hash=$1`, [sha256(session)]);
    return r.rows[0] || null;
  } catch (e) { console.error('accountFromSession', e.message); return null; }
}
async function loadAccountFriends(accountId) {
  if (!accountsEnabled()) return;
  try {
    const r = await dbQuery(
      `SELECT a.* FROM watch_friendships f
       JOIN watch_accounts a ON a.id = CASE WHEN f.a=$1 THEN f.b ELSE f.a END
       WHERE f.a=$1 OR f.b=$1`, [accountId]);
    for (const row of r.rows) {
      if (!users.has(row.id)) {
        users.set(row.id, {
          userId: row.id, name: row.name, friendCode: row.friend_code,
          avatar: JSON.stringify({ e: row.emoji || '🍿', c: row.color || '#ff2e78' }),
          ws: null, roomCode: null, lastSeen: 0, accountId: row.id,
          handle: row.handle, verified: !!row.verified, isCreatorAccount: !!row.is_creator,
          bio: row.bio || '',
        });
        codeIndex.set(row.friend_code, row.id);
      }
      makeFriends(accountId, row.id);
    }
  } catch (e) { console.error('loadAccountFriends', e.message); }
}

// ---------- perfil: seguir/curtir reais (v1.5.0) ----------
// Protocolo:
//   cliente -> {t:'profile', action:'stats'|'follow'|'unfollow'|'like'|'unlike',
//               targetUserId?}   (sem targetUserId = o próprio perfil)
//   servidor -> {t:'profile', action, ok:true, targetUserId,
//                stats:{followers,following,likes,isFollowing,liked}}
//               {t:'profile', action, ok:false, code, message} (erro honesto)
// Contagens sempre do Postgres; sem banco, ok:false — nada inventado.
function identityKeyOf(user) {
  return user.accountId ? 'acc:' + user.accountId : 'usr:' + user.userId;
}
async function resolveProfileTarget(user, rawTarget) {
  const targetId = clean(rawTarget, 64);
  if (!targetId) return { key: identityKeyOf(user), userId: user.userId };
  const known = users.get(targetId);
  if (known) return { key: identityKeyOf(known), userId: known.userId };
  // accountId de conta que não está online agora: confirma no banco.
  if (targetId.startsWith('acc_') && accountsEnabled()) {
    const r = await dbQuery('SELECT id FROM watch_accounts WHERE id=$1', [targetId]);
    if (r.rows.length) return { key: 'acc:' + targetId, userId: targetId };
  }
  return null;
}
async function profileStats(meKey, targetKey) {
  const count = async (sql, params) => {
    const r = await dbQuery(sql, params);
    return parseInt(r.rows[0] && r.rows[0].c, 10) || 0;
  };
  const [followers, following, likes, isFollowing, liked] = await Promise.all([
    count('SELECT COUNT(*) AS c FROM watch_follows WHERE target=$1', [targetKey]),
    count('SELECT COUNT(*) AS c FROM watch_follows WHERE follower=$1', [targetKey]),
    count('SELECT COUNT(*) AS c FROM watch_profile_likes WHERE target=$1', [targetKey]),
    count('SELECT COUNT(*) AS c FROM watch_follows WHERE follower=$1 AND target=$2', [meKey, targetKey]),
    count('SELECT COUNT(*) AS c FROM watch_profile_likes WHERE liker=$1 AND target=$2', [meKey, targetKey]),
  ]);
  return { followers, following, likes, isFollowing: isFollowing > 0, liked: liked > 0 };
}
async function handleProfile(user, msg) {
  const action = clean(msg.action, 16);
  const fail = (code, message) => send(user.ws, { t: 'profile', action, ok: false, code, message });
  if (!['stats', 'follow', 'unfollow', 'like', 'unlike'].includes(action)) {
    return fail('unknown-action', 'Ação de perfil desconhecida.');
  }
  if (!accountsEnabled()) {
    return fail('no-database',
      'Seguir e curtir ainda não foram ligados (sem banco permanente). Nada foi salvo.');
  }
  try {
    const target = await resolveProfileTarget(user, msg.targetUserId);
    if (!target) return fail('target-not-found', 'Pessoa não encontrada.');
    const meKey = identityKeyOf(user);
    if (action !== 'stats' && target.key === meKey) {
      return fail('self-profile',
        action.startsWith('like') || action === 'unlike'
          ? 'Você não pode curtir o próprio perfil.'
          : 'Você não pode seguir a si mesmo.');
    }
    if (action === 'follow') {
      await dbQuery('INSERT INTO watch_follows(follower,target) VALUES($1,$2) ON CONFLICT DO NOTHING',
        [meKey, target.key]);
    } else if (action === 'unfollow') {
      await dbQuery('DELETE FROM watch_follows WHERE follower=$1 AND target=$2', [meKey, target.key]);
    } else if (action === 'like') {
      await dbQuery('INSERT INTO watch_profile_likes(liker,target) VALUES($1,$2) ON CONFLICT DO NOTHING',
        [meKey, target.key]);
    } else if (action === 'unlike') {
      await dbQuery('DELETE FROM watch_profile_likes WHERE liker=$1 AND target=$2', [meKey, target.key]);
    }
    const stats = await profileStats(meKey, target.key);
    return send(user.ws, { t: 'profile', action, ok: true, targetUserId: target.userId, stats });
  } catch (e) {
    console.error('handleProfile', action, e.message);
    return fail('server-error', 'Erro ao salvar no perfil. Tenta de novo em instantes.');
  }
}

// ---------- painel do CRIADOR (THS WATCH PARTY ADMIN) ----------
function buildAdminSnapshot() {
  const allUsers = [...users.values()]
    .sort((a, b) => (b.ws ? 1 : 0) - (a.ws ? 1 : 0))
    .slice(0, 200)
    .map(u => {
      const room = u.roomCode ? rooms.get(u.roomCode) : null;
      return {
        userId: u.userId, name: u.name, friendCode: u.friendCode,
        handle: u.handle || null, verified: isVerifiedUser(u), isCreator: isCreatorUser(u),
        online: !!u.ws, account: !!u.accountId,
        roomCode: u.roomCode || null, roomName: room ? room.name : null,
      };
    });
  const allRooms = [...rooms.values()].map(r => ({
    code: r.code, name: r.name, description: r.description || '',
    icon: ROOM_ICONS.includes(r.icon) ? r.icon : 'cinema',
    isPublic: r.isPublic, limit: r.limit,
    count: visibleCount(r), totalMembers: r.members.size,
    ownerId: r.adminId, ownerName: (users.get(r.adminId) || {}).name || '—',
    watching: r.watch || null, createdAt: r.createdAt,
    members: [...r.members.values()].map(m => {
      const u = users.get(m.userId);
      return {
        userId: m.userId, name: u ? u.name : m.name,
        handle: u ? (u.handle || null) : null,
        verified: u ? isVerifiedUser(u) : verifiedUsers.has(m.userId),
        isCreator: u ? isCreatorUser(u) : false,
        isOwner: m.userId === r.adminId, isCoAdmin: r.coAdmins.has(m.userId),
        muted: !!m.muted, camera: !!m.camera, invisible: !!m.invisible,
      };
    }),
  })).sort((a, b) => b.count - a.count);
  return {
    stats: {
      online: [...users.values()].filter(u => u.ws).length,
      rooms: rooms.size,
      publicRooms: allRooms.filter(r => r.isPublic).length,
      privateRooms: allRooms.filter(r => !r.isPublic).length,
      accounts: accountsEnabled(),
      storage: accountsEnabled() ? 'postgres' : 'memory',
    },
    users: allUsers,
    rooms: allRooms,
    verified: [...verifiedUsers],
    bans: [...globalBans.entries()].map(([userId, v]) => ({ userId, name: v.name, ts: v.ts })),
    creator: creator ? {
      name: creator.name, userId: creator.userId, claimedAt: creator.claimedAt,
      // Só booleanos: e-mail do Google e hash de senha nunca saem daqui.
      hasPassword: !!creator.passHash, googleLinked: !!creator.googleEmail,
    } : null,
  };
}
function adminReply(user, action, extra) {
  send(user.ws, { t: 'watch-admin', action, ok: true, ...(extra || {}) });
}
function adminError(user, action, code, message) {
  send(user.ws, { t: 'watch-admin', action, ok: false, code, message });
}
// Limpeza de memória do reset (v1.6.0), só depois do commit no banco.
// Apaga só o estado Watch: criador, selos, bans globais, pedidos de
// amizade, tokens do criador e retornos do Google pendentes. Usuário
// conectado NÃO cai e sala nenhuma fecha (FF Voice/THS Party/LUDO seguem
// na mesma sala): só perde a identidade de conta/selo/criador e continua
// como convidado com o mesmo userId/nome/código. Amizades em memória,
// código de amigo, convites e salas são compartilhados com os outros
// apps e ficam intocados. Placeholder offline de conta (carregado só
// pra lista de amigos) some de vez.
function clearWatchMemory() {
  creator = null;
  verifiedUsers.clear();
  globalBans.clear();
  friendRequests.clear();
  creatorTokens.clear();
  googlePending.clear();
  googleStates.clear();
  const affectedRooms = new Set();
  const affectedUsers = [];
  for (const u of [...users.values()]) {
    const hadWatchIdentity = !!(u.accountId || u.handle || u.verified ||
      u.isCreatorAccount || u.isCreatorAdmin || u.creatorTokenOk);
    if (!u.ws && u.accountId) {
      if (u.friendCode && codeIndex.get(u.friendCode) === u.userId) {
        codeIndex.delete(u.friendCode);
      }
      users.delete(u.userId);
      continue;
    }
    if (!hadWatchIdentity) continue;
    u.accountId = null;
    u.handle = null;
    u.verified = false;
    u.isCreatorAccount = false;
    u.isCreatorAdmin = false;
    u.creatorTokenOk = false;
    u.bio = '';
    affectedUsers.push(u);
    const room = u.roomCode ? rooms.get(u.roomCode) : null;
    if (room) affectedRooms.add(room);
  }
  // Quem está na sala vê selo/@/CRIADOR sumirem; a sala continua de pé.
  for (const room of affectedRooms) broadcastRoom(room);
  for (const u of affectedUsers) if (u.ws) notifyFriendsPresence(u);
  if (affectedUsers.length) broadcastPublicRooms();
}
async function handleWatchAdmin(user, msg) {
  const action = clean(msg.action, 28);
  if (action === 'status') {
    return adminReply(user, action, {
      claimed: !!creator, youAreCreator: !!user.isCreatorAdmin,
      hasPassword: !!(creator && creator.passHash),
      googleLinked: !!(creator && creator.googleEmail),
      storage: accountsEnabled() ? 'postgres' : 'memory',
      googleConfigured: googleConfigured(),
    });
  }
  if (action === 'reset-watch-party') {
    // Apagar tudo do Watch Party e começar do zero (v1.6.0). Protegido
    // pela chave do criador (só o app Admin carrega) + confirmação exata;
    // não exige login de criador, pra funcionar mesmo com o criador
    // reivindicado por outra conexão. Escopo fechado: só as 6 tabelas
    // watch_* e o estado Watch em memória — salas/usuários de FF Voice,
    // THS Party e THS LUDO não são derrubados.
    const secret = String(msg.secret || '');
    if (!secret || !safeEqualHex(sha256(secret), CREATOR_CLAIM_HASH)) {
      return adminError(user, action, 'bad-secret',
        'Este aparelho não tem a chave do criador. Nada foi apagado.');
    }
    if (String(msg.confirm || '') !== WATCH_RESET_CONFIRM) {
      return adminError(user, action, 'bad-confirm',
        'Confirmação incorreta. Nada foi apagado.');
    }
    if (!accountsEnabled()) {
      return adminError(user, action, 'no-database',
        'O banco permanente não está ligado neste servidor. Nada foi apagado.');
    }
    if (watchResetInProgress) {
      return adminError(user, action, 'reset-in-progress',
        'Já tem um reset do Watch Party acontecendo. Espera ele terminar.');
    }
    watchResetInProgress = true;
    adminStateEpoch += 1; // timer de persistência já agendado não grava mais
    clearTimeout(adminSaveTimer);
    adminSaveTimer = null;
    try {
      // INSERT do estado do criador já em andamento termina ANTES do
      // DELETE, pra linha dele ser apagada junto e não ressuscitar depois.
      if (adminSaveInFlight) await adminSaveInFlight;
      const deleted = await resetWatchPartyDb();
      clearWatchMemory();
      const total = WATCH_TABLES.reduce((sum, t) => sum + deleted[t], 0);
      console.log('Reset do Watch Party concluído:', JSON.stringify(deleted));
      return adminReply(user, action, { reset: true, deleted, total, claimed: false });
    } catch (e) {
      console.error('reset-watch-party', e.message);
      return adminError(user, action, 'reset-failed',
        'Não deu pra apagar agora (erro no banco). Nada foi apagado; tenta de novo.');
    } finally {
      watchResetInProgress = false;
    }
  }
  if (action === 'claim') {
    const secret = String(msg.secret || '');
    if (!secret || !safeEqualHex(sha256(secret), CREATOR_CLAIM_HASH)) {
      return adminError(user, action, 'bad-secret',
        'Este aparelho não tem a chave do criador. O Admin só funciona no celular do criador.');
    }
    // A senha nasce dentro do Admin e viaja só pela conexão segura até aqui,
    // onde vira hash com salt. Nunca vai pro chat nem fica em código.
    const password = String(msg.password || '');
    if (password.length < 6) {
      return adminError(user, action, 'invalid-password', 'Crie a senha do criador (6+ caracteres) dentro do Admin.');
    }
    const salt = crypto.randomBytes(16).toString('hex');
    // Claim também é o caminho de criar/trocar a senha depois do Google
    // direto (v1.6.0): mantém claimedAt e o e-mail do Google já amarrado
    // (claim nunca troca o e-mail do criador).
    creator = {
      userId: user.userId,
      name: clean(msg.name, 24) || (creator && creator.name) || user.name,
      passHash: scryptHash(password, salt), salt,
      claimedAt: creator ? creator.claimedAt : now(),
      googleEmail: creator ? (creator.googleEmail || null) : null,
    };
    user.isCreatorAdmin = true;
    verifiedUsers.add(user.userId);
    persistAdminState();
    return adminReply(user, action, { snapshot: buildAdminSnapshot() });
  }
  if (action === 'login') {
    if (!creator) {
      return adminError(user, action, 'not-claimed',
        'O criador ainda não foi reivindicado neste servidor. Entra com o Google ou reivindique criando sua senha.');
    }
    if (!creator.passHash || !creator.salt) {
      // Criador reivindicado direto pelo Google (v1.6.0): ainda não tem
      // senha. Mensagem clara, sem tentar conferir hash que não existe.
      return adminError(user, action, 'no-password',
        'O CRIADOR entrou pelo Google e ainda não tem senha. Entra com o Google ou cria a senha no Admin.');
    }
    const password = String(msg.password || '');
    if (!safeEqualHex(scryptHash(password, creator.salt), creator.passHash)) {
      return adminError(user, action, 'wrong-password', 'Senha do criador errada.');
    }
    user.isCreatorAdmin = true;
    creator.userId = user.userId;
    if (clean(msg.name, 24)) creator.name = clean(msg.name, 24);
    verifiedUsers.add(user.userId);
    persistAdminState();
    return adminReply(user, action, { snapshot: buildAdminSnapshot() });
  }
  if (action === 'google-login') {
    // Google direto no Admin (v1.6.0), só do criador:
    // - sem criador reivindicado: Google + chave do Admin reivindica na
    //   hora, SEM senha obrigatória (passHash/salt null; a senha pode ser
    //   criada depois pelo claim, que mantém este e-mail);
    // - criador sem e-mail amarrado: Google + chave amarra o e-mail;
    // - e-mail já amarrado: só esse Google entra (outro e-mail é recusado
    //   mesmo com a chave), e o certo entra direto, sem chave.
    const pending = googlePending.get(clean(msg.code, 100));
    if (!pending || pending.exp < now()) {
      return adminError(user, action, 'google-expired', 'O retorno do Google expirou. Tenta de novo.');
    }
    googlePending.delete(clean(msg.code, 100));
    if (creator && creator.googleEmail) {
      if (pending.email !== creator.googleEmail) {
        return adminError(user, action, 'google-not-creator',
          'Esse Google não é o do criador. O Admin é restrito ao criador.');
      }
    } else {
      const secret = String(msg.secret || '');
      if (!secret || !safeEqualHex(sha256(secret), CREATOR_CLAIM_HASH)) {
        return adminError(user, action, 'bad-secret',
          'Este aparelho não tem a chave do criador. O Admin só funciona no celular do criador.');
      }
      if (!creator) {
        creator = {
          userId: user.userId,
          name: clean(pending.name, 24) || clean(msg.name, 24) || user.name,
          passHash: null, salt: null,
          claimedAt: now(),
          googleEmail: pending.email,
        };
      } else {
        creator.googleEmail = pending.email;
      }
    }
    user.isCreatorAdmin = true;
    creator.userId = user.userId;
    verifiedUsers.add(user.userId);
    persistAdminState();
    return adminReply(user, action, { snapshot: buildAdminSnapshot() });
  }
  if (!user.isCreatorAdmin) {
    return adminError(user, action, 'not-creator', 'Só o CRIADOR pode fazer isso.');
  }
  switch (action) {
    case 'snapshot':
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    case 'enter-room': {
      const code = clean(msg.code, 12).toUpperCase();
      const room = rooms.get(code);
      if (!room) return adminError(user, action, 'room-not-found', 'Sala não encontrada.');
      joinRoom(user, room, { invisible: msg.invisible !== false });
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'close-room': {
      const code = clean(msg.code, 12).toUpperCase();
      const room = rooms.get(code);
      if (!room) return adminError(user, action, 'room-not-found', 'Sala não encontrada.');
      const members = [...room.members.values()];
      ludoDestroy(room);
      rooms.delete(code);
      for (const m of members) {
        const u = users.get(m.userId);
        if (u) { u.roomCode = null; notifyFriendsPresence(u); }
        sendToUser(m.userId, { t: 'room-closed', code, message: 'O CRIADOR encerrou a sala.' });
      }
      broadcastPublicRooms();
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'kick': {
      const code = clean(msg.code, 12).toUpperCase();
      const targetId = clean(msg.userId, 64);
      const room = rooms.get(code);
      if (!room || !room.members.has(targetId)) {
        return adminError(user, action, 'not-member', 'Pessoa não está nessa sala.');
      }
      if (targetId === user.userId) return adminError(user, action, 'invalid', 'Você não pode se expulsar.');
      const target = users.get(targetId);
      room.coAdmins.delete(targetId);
      if (target) {
        sendToUser(targetId, { t: 'kicked', code, banned: false, message: 'Você foi removido da sala pelo CRIADOR.' });
        leaveRoom(target, 'kicked');
      } else {
        room.members.delete(targetId);
        broadcastRoom(room); broadcastPublicRooms();
      }
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'ban': {
      const targetId = clean(msg.userId, 64);
      if (!targetId || targetId === user.userId) {
        return adminError(user, action, 'invalid', 'Você não pode se banir.');
      }
      const target = users.get(targetId);
      globalBans.set(targetId, { name: target ? target.name : clean(msg.name, 24) || '—', ts: now() });
      persistAdminState();
      if (target && target.ws) {
        send(target.ws, { t: 'banned-global', message: 'Você foi banido pelo criador.' });
        if (target.roomCode) leaveRoom(target, 'banned');
        try { target.ws.close(4003, 'banned'); } catch (_) {}
      }
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'unban': {
      globalBans.delete(clean(msg.userId, 64));
      persistAdminState();
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'verify': {
      const targetId = clean(msg.userId, 64);
      const verified = !!msg.verified;
      if (!targetId) return adminError(user, action, 'invalid', 'Pessoa não informada.');
      if (creator && targetId === creator.userId && !verified) {
        return adminError(user, action, 'creator-always-verified', 'O CRIADOR sempre tem o selo.');
      }
      if (verified) verifiedUsers.add(targetId); else verifiedUsers.delete(targetId);
      const target = users.get(targetId);
      if (target) target.verified = verified;
      if (accountsEnabled() && targetId.startsWith('acc_')) {
        try { await dbQuery('UPDATE watch_accounts SET verified=$1 WHERE id=$2', [verified, targetId]); }
        catch (e) { console.error('verify db', e.message); }
      }
      persistAdminState();
      if (target) {
        notifyFriendsPresence(target);
        const room = target.roomCode ? rooms.get(target.roomCode) : null;
        if (room) broadcastRoom(room);
      }
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'announce': {
      const text = clean(msg.text, 400);
      if (!text) return adminError(user, action, 'invalid', 'Escreva o aviso.');
      for (const u of users.values()) {
        if (u.ws) send(u.ws, { t: 'announcement', text, from: 'CRIADOR', ts: now() });
      }
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    case 'creator-token': {
      const token = crypto.randomBytes(24).toString('hex');
      creatorTokens.set(token, { userId: creator.userId, exp: now() + 10 * 60_000 });
      return adminReply(user, action, { token, userId: creator.userId, name: creator.name });
    }
    case 'sync-state': {
      // O Admin guarda selos/bans no aparelho e reaplica se o servidor
      // reiniciou sem banco — o controle nunca fica decorativo.
      for (const id of Array.isArray(msg.verified) ? msg.verified.slice(0, 500) : []) {
        const vid = clean(id, 64);
        if (vid) { verifiedUsers.add(vid); const u = users.get(vid); if (u) u.verified = true; }
      }
      for (const b of Array.isArray(msg.bans) ? msg.bans.slice(0, 500) : []) {
        const bid = clean(b && b.userId, 64);
        if (bid && bid !== user.userId && !globalBans.has(bid)) {
          globalBans.set(bid, { name: clean(b.name, 24) || '—', ts: b.ts || now() });
          const target = users.get(bid);
          if (target && target.ws) {
            send(target.ws, { t: 'banned-global', message: 'Você foi banido pelo criador.' });
            if (target.roomCode) leaveRoom(target, 'banned');
            try { target.ws.close(4003, 'banned'); } catch (_) {}
          }
        }
      }
      persistAdminState();
      return adminReply(user, action, { snapshot: buildAdminSnapshot() });
    }
    default:
      return adminError(user, action, 'unknown-action', 'Ação de admin desconhecida.');
  }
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
      // Bio (v1.5.0): cliente antigo não manda e não apaga a que já existe.
      if (typeof msg.bio === 'string') user.bio = clean(msg.bio, 160);
      if (msg.bio === null) user.bio = '';
      if (user.accountId && accountsEnabled()) {
        let emoji = null, color = null;
        try { const a = JSON.parse(user.avatar || '{}'); emoji = a.e || null; color = a.c || null; } catch (_) {}
        dbQuery('UPDATE watch_accounts SET name=$1, emoji=$2, color=$3, bio=$4 WHERE id=$5',
          [user.name, emoji, color, user.bio || '', user.accountId])
          .catch(e => console.error('update-profile db', e.message));
      }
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
        description: clean(msg.description, 120),
        icon: ROOM_ICONS.includes(msg.icon) ? msg.icon : 'cinema',
        isPublic: !!msg.isPublic,
        adminId: user.userId,
        members: new Map(), banned: new Set(), coAdmins: new Set(), chat: [],
        createdAt: now(), emptySince: null, emptyTimer: null,
        ludo: null, ludoSeq: 0, watch: null,
      };
      rooms.set(code, room);
      joinRoom(user, room);
      return;
    }

    case 'join-room': {
      const code = clean(msg.code, 12).toUpperCase();
      const room = rooms.get(code);
      if (!room) return err(ws, 'room-not-found', 'Sala não encontrada. Confira o código.');
      if (globalBans.has(user.userId)) return err(ws, 'banned-global', 'Você foi banido pelo criador.');
      if (room.banned.has(user.userId)) return err(ws, 'banned', 'Você foi bloqueado desta sala.');
      if (!room.members.has(user.userId) && visibleCount(room) >= room.limit) {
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
      send(ws, { t: 'public-rooms', rooms: publicRoomsList(user.userId) });
      return;

    case 'set-prefs': {
      // Preferências impostas no servidor (v1.4.0): restringir convites
      // (só amigos convidam) e ocultar presença pra não-amigos.
      user.prefs = {
        restrictInvites: !!(msg.prefs && msg.prefs.restrictInvites),
        hidePresence: !!(msg.prefs && msg.prefs.hidePresence),
      };
      send(ws, { t: 'prefs', prefs: user.prefs });
      broadcastPublicRooms();
      return;
    }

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

    case 'typing': {
      // "Digitando…" de verdade (v1.5.0): repassa pros outros membros
      // visíveis da sala. Rate-limit simples por usuário; parar de digitar
      // (typing:false) sempre passa, pra indicador nunca ficar preso.
      const room = rooms.get(user.roomCode || '');
      if (!room) return;
      const member = room.members.get(user.userId);
      if (!member || member.invisible) return; // invisível não se revela digitando
      const typing = !!msg.typing;
      const t = now();
      if (typing && user.lastTypingRelayAt && t - user.lastTypingRelayAt < TYPING_RATE_MS) return;
      user.lastTypingRelayAt = typing ? t : 0;
      for (const m of room.members.values()) {
        if (m.userId !== user.userId && !m.invisible) {
          sendToUser(m.userId, { t: 'typing', userId: user.userId, name: user.name, typing });
        }
      }
      return;
    }

    case 'profile':
      handleProfile(user, msg);
      return;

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
      // THS WATCH PARTY: só o título do que assistem, pra lista pública e
      // pro painel do criador. O link do filme não fica guardado aqui.
      if (msg.data.kind === 'watch' && msg.data.a === 'state' && room.adminId === user.userId) {
        const v = msg.data.state && msg.data.state.video;
        // Miniatura real só do YouTube, derivada aqui do id do vídeo
        // (nunca URL de imagem vinda do cliente). Outros sites: null,
        // e o app mostra a arte do site — sem imagem inventada.
        const ytId = v && typeof v.ytId === 'string' && /^[A-Za-z0-9_-]{6,20}$/.test(v.ytId) ? v.ytId : null;
        const next = v ? {
          title: clean(v.title, 90) || 'Filme', type: clean(v.type, 12),
          siteName: clean(v.siteName, 40) || null,
          thumb: ytId ? 'https://i.ytimg.com/vi/' + ytId + '/hqdefault.jpg' : null,
          playing: !!msg.data.state.playing, updatedAt: now(),
        } : null;
        const changed = JSON.stringify(room.watch && [room.watch.title, room.watch.thumb, room.watch.playing]) !==
          JSON.stringify(next && [next.title, next.thumb, next.playing]);
        room.watch = next;
        if (changed) { broadcastPublicRooms(); notifyAdmins(); }
      }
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
      makeFriends(user.userId, friend.userId);
      send(ws, { t: 'friends', friends: friendsList(user.userId) });
      sendToUser(friend.userId, { t: 'friend-added', friend: friendView(user) });
      sendToUser(friend.userId, { t: 'friends', friends: friendsList(friend.userId) });
      return;
    }

    case 'remove-friend': {
      const fid = clean(msg.userId, 64);
      if (friendships.has(user.userId)) friendships.get(user.userId).delete(fid);
      if (friendships.has(fid)) friendships.get(fid).delete(user.userId);
      removeFriendshipDb(user.userId, fid);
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
      if (room.adminId !== user.userId && !room.coAdmins.has(user.userId) && !user.isCreatorAdmin) {
        return err(ws, 'invite-not-allowed', 'Só o dono e o admin podem convidar amigos pra esta sala.');
      }
      const target = users.get(to);
      if (!target) return err(ws, 'friend-not-found', 'Amigo não encontrado.');
      if (room.members.has(to)) return err(ws, 'already-in-room', 'Ele já está na sala.');
      // Restringir convites: só amigos podem convidar (imposto aqui).
      if (target.prefs && target.prefs.restrictInvites && !user.isCreatorAdmin) {
        const set = friendships.get(to);
        if (!set || !set.has(user.userId)) {
          return err(ws, 'invites-restricted', target.name + ' só aceita convites de amigos.');
        }
      }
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

    // ----- pedidos de amizade (aceitar/recusar) -----
    case 'friend-request': {
      let target = null;
      const byCode = clean(msg.code, 12).toUpperCase();
      const byId = clean(msg.userId, 64);
      if (byCode) {
        const fid = codeIndex.get(byCode);
        target = fid ? users.get(fid) : null;
        if (!target) return err(ws, 'friend-not-found',
          'Código não encontrado. Peça pro seu amigo abrir o app uma vez e confira o código.');
      } else if (byId) {
        target = users.get(byId) || null;
        if (!target) return err(ws, 'friend-not-found', 'Pessoa não encontrada.');
      } else return err(ws, 'invalid', 'Informe o código ou a pessoa.');
      if (target.userId === user.userId) return err(ws, 'self-friend', 'Esse é você mesmo 😄');
      if ((friendships.get(user.userId) || new Set()).has(target.userId)) {
        return err(ws, 'already-friends', 'Vocês já são amigos!');
      }
      const request = {
        from: user.userId, fromName: user.name, fromHandle: user.handle || null,
        fromVerified: isVerifiedUser(user), ts: now(),
      };
      const list = (friendRequests.get(target.userId) || []).filter(r => r.from !== user.userId);
      list.push(request);
      friendRequests.set(target.userId, list.slice(-30));
      if (target.ws) send(target.ws, { t: 'friend-request', request });
      send(ws, { t: 'friend-request-sent', to: target.userId });
      return;
    }

    case 'friend-request-response': {
      const from = clean(msg.from, 64);
      const accepted = !!msg.accepted;
      const list = friendRequests.get(user.userId) || [];
      const existed = list.some(r => r.from === from);
      friendRequests.set(user.userId, list.filter(r => r.from !== from));
      if (!existed) return err(ws, 'request-not-found', 'Esse pedido não existe mais.');
      if (accepted) {
        makeFriends(user.userId, from);
        send(ws, { t: 'friends', friends: friendsList(user.userId) });
        sendToUser(from, { t: 'friends', friends: friendsList(from) });
        sendToUser(from, { t: 'friend-added', friend: friendView(user) });
      }
      sendToUser(from, {
        t: 'friend-request-response', from: user.userId, fromName: user.name, accepted,
      });
      return;
    }

    case 'account':
      handleAccount(user, ws, msg);
      return;

    case 'watch-admin':
      handleWatchAdmin(user, msg);
      return;

    // ----- administrador -----
    case 'admin': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      const isOwner = room.adminId === user.userId || !!user.isCreatorAdmin;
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
        if (typeof msg.description === 'string') room.description = clean(msg.description, 120);
        if (msg.description === null) room.description = '';
        if (ROOM_ICONS.includes(msg.icon)) room.icon = msg.icon;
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
const server = http.createServer(async (req, res) => {
  const url = (req.url || '/').split('?')[0];
  const query = new URL(req.url || '/', 'http://localhost').searchParams;
  if (url === '/api/auth/google/start') {
    if (!googleConfigured()) {
      res.writeHead(503, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end('<h1>Login com Google ainda não foi ligado</h1><p>O criador ainda não configurou as chaves do Google no servidor.</p>');
      return;
    }
    const state = crypto.randomBytes(18).toString('hex');
    googleStates.set(state, { admin: query.get('admin') === '1', exp: now() + 10 * 60_000 });
    const params = new URLSearchParams({
      client_id: GOOGLE_CLIENT_ID, redirect_uri: GOOGLE_REDIRECT_URI,
      response_type: 'code', scope: 'openid email profile', state,
      prompt: 'select_account',
    });
    res.writeHead(302, { Location: GOOGLE_AUTH_URL + '?' + params.toString() });
    res.end();
    return;
  }
  if (url === '/api/auth/google/callback') {
    const fail = message => {
      res.writeHead(400, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end('<meta name="viewport" content="width=device-width,initial-scale=1">' +
        '<body style="background:#0b0714;color:#f4efff;font-family:sans-serif;text-align:center;padding:48px 20px">' +
        '<h1>😕 Não deu pra entrar com o Google</h1><p>' + message + '</p>' +
        '<p>Volta pro aplicativo e tenta de novo.</p></body>');
    };
    if (!googleConfigured()) return fail('O login com Google ainda não foi ligado pelo criador.');
    const stateInfo = googleStates.get(query.get('state') || '');
    if (!stateInfo || stateInfo.exp < now()) return fail('Esse retorno expirou.');
    googleStates.delete(query.get('state'));
    const code = query.get('code');
    if (!code) return fail('O Google não devolveu o código de entrada.');
    try {
      const tokenRes = await fetch(GOOGLE_TOKEN_URL, {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: new URLSearchParams({
          code, client_id: GOOGLE_CLIENT_ID, client_secret: GOOGLE_CLIENT_SECRET,
          redirect_uri: GOOGLE_REDIRECT_URI, grant_type: 'authorization_code',
        }).toString(),
      });
      const tokenData = await tokenRes.json();
      if (!tokenRes.ok || !tokenData.id_token) return fail('O Google recusou a troca do código.');
      const infoRes = await fetch(GOOGLE_TOKENINFO_URL + '?id_token=' + encodeURIComponent(tokenData.id_token));
      const info = await infoRes.json();
      if (!infoRes.ok || !info.sub || !info.email) return fail('Não consegui confirmar sua conta Google.');
      if (info.aud && info.aud !== GOOGLE_CLIENT_ID) return fail('Conta Google de outro aplicativo.');
      if (String(info.email_verified) !== 'true') return fail('Seu e-mail do Google ainda não é verificado.');
      const appCode = crypto.randomBytes(24).toString('hex');
      googlePending.set(appCode, {
        sub: String(info.sub), email: String(info.email).toLowerCase(),
        name: clean(info.name, 24), admin: !!stateInfo.admin, exp: now() + 5 * 60_000,
      });
      const scheme = stateInfo.admin ? 'thswatchadmin' : 'thswatch';
      res.writeHead(302, { Location: scheme + '://auth?code=' + appCode });
      res.end();
      return;
    } catch (e) {
      console.error('google callback', e.message);
      return fail('Erro ao falar com o Google. Tenta de novo em instantes.');
    }
  }
  if (url === '/api/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      ok: true, app: 'ff-voice-party', version: SERVER_VERSION,
      features: ['camera', 'room-games', 'ludo-authority', 'watch-party', 'friend-requests',
        'verified-seal', 'creator-admin', 'room-description', 'typing',
        'creator-google-direct', 'watch-reset',
        ...(accountsEnabled() ? ['accounts', 'profile-social'] : [])],
      storage: accountsEnabled() ? 'postgres' : 'memory',
      accounts: accountsEnabled(),
      google: { configured: googleConfigured() },
      online: [...users.values()].filter(u => u.ws && u.ws.readyState === 1).length,
      // Só sala com gente: sala vazia na graça de reconexão não conta.
      rooms: [...rooms.values()].filter(r => r.members.size > 0).length, ts: now(),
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

  ws.on('message', async (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!msg || typeof msg.t !== 'string') return;

    if (!user) {
      if (msg.t === 'account') { handleAccount(null, ws, msg); return; }
      if (msg.t !== 'register') return err(ws, 'not-registered', 'Registre-se primeiro.');
      let userId = clean(msg.userId, 64);
      let name = clean(msg.name, 24);
      let friendCode = clean(msg.friendCode, 12).toUpperCase();
      if (!userId || !name) return err(ws, 'invalid-register', 'Nome e identificação são obrigatórios.');
      // Conta com e-mail: a sessão manda na identidade (amigos/selo/@ da conta).
      const accountRow = msg.session ? await accountFromSession(clean(msg.session, 200)) : null;
      if (accountRow) {
        userId = accountRow.id;
        name = accountRow.name;
        friendCode = accountRow.friend_code;
      }
      if (globalBans.has(userId)) {
        send(ws, { t: 'banned-global', message: 'Você foi banido pelo criador.' });
        try { ws.close(4003, 'banned'); } catch (_) {}
        return;
      }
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
      if (accountRow) {
        u.accountId = accountRow.id;
        u.handle = accountRow.handle;
        u.bio = accountRow.bio || '';
        u.verified = !!accountRow.verified || verifiedUsers.has(userId);
        u.isCreatorAccount = !!accountRow.is_creator;
        if (!msg.avatar) {
          u.avatar = JSON.stringify({ e: accountRow.emoji || '🍿', c: accountRow.color || '#ff2e78' });
        }
        await loadAccountFriends(userId);
      }
      // Token curto do Admin: abre o app do povo já como CRIADOR com selo.
      const ct = msg.creatorToken ? creatorTokens.get(clean(msg.creatorToken, 100)) : null;
      u.creatorTokenOk = !!(ct && ct.exp > now() && ct.userId === userId);
      if (u.creatorTokenOk) verifiedUsers.add(userId);
      u.ws = ws;
      u.lastSeen = now();
      codeIndex.set(friendCode, userId);
      user = u;
      clearTimeout(registerTimer);
      send(ws, {
        t: 'registered',
        you: publicUser(u),
        friends: friendsList(userId),
        publicRooms: publicRoomsList(userId),
        invites: inviteHistory.get(userId) || [],
        friendRequests: friendRequests.get(userId) || [],
        server: {
          version: SERVER_VERSION, accounts: accountsEnabled(),
          storage: accountsEnabled() ? 'postgres' : 'memory',
          googleConfigured: googleConfigured(),
        },
        roomCode: u.roomCode,
      });
      notifyFriendsPresence(u);
      notifyAdmins();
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

initDb().catch(e => console.error('initDb', e.message));
server.listen(PORT, () => {
  console.log('FF VOICE PARTY servidor v' + SERVER_VERSION + ' ouvindo na porta ' + PORT);
});
