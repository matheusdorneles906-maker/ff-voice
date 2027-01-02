// FF VOICE PARTY — servidor de sinalização, salas, amigos e chat.
// Node + ws. Estado 100% em memória (zera ao reiniciar o servidor):
// usuários conhecidos, salas, presença, convites. A voz em si é WebRTC
// ponto a ponto entre os aparelhos; aqui só passa sinalização e texto.
// Também hospeda a autoridade do THS LUDO (mensagens {t:'ludo'}): o servidor
// valida turno/peça, gera o dado e joga por bots/desconectados/abandonados.
// O relay 'game'/'game-to' (THS Party e Ludo antigo) segue intocado.
//
// v1.7.0 + Planeta (THEUS PARTY, retrocompatível): dono pode mostrar a
// sala no globo ({globe:{enabled,countryCode,city}} no create-room e no
// admin update-room). Só país (centro arredondado da tabela) + cidade
// escrita pelo dono se ele quiser — nunca localização precisa, nunca o
// centro do nearby. Lista do globo ({t:'list-globe-rooms'} ->
// {t:'globe-rooms',rooms,countries}): só sala com gente conectada e
// permissão do dono; public aparece pra todos, friends-only só pra
// amigos do dono (e dono/membros), invite-only e nearby NUNCA aparecem.
// approxPlace {country,countryCode,city,lat,lng} (lat/lng = centro do
// país, 1 casa) também vai na lista pública quando o globo permite
// pra quem está olhando. Reset apaga a configuração do Planeta das salas.
// v1.7.0 (THEUS PARTY, retrocompatível): modos de entrada da sala
// trocáveis pelo dono (public/invite-only/friends-only/nearby impostos
// no join/list/convite; nearby só com localização aproximada arredondada
// em memória, sem persistir nem expor centro), like persistente do vídeo
// atual, menções @ validadas por participante, imagem/GIF no chat com
// validação e peer-joined com avatar. Perfil/estatísticas reais por
// conta Watch ({t:'watch-profile'}: tempo conectado de sessões WS
// autenticadas com checkpoint, maior sala, histórico assistido validado,
// galeria, redes sociais, favoritos sincronizados, períodos dia/mês/ano
// de eventos datados) e convites pendentes reais pra home
// ({t:'pending-invites'} + registered.pendingInvites, com miniatura/
// título/membros/+N e expiração). Reset apaga também as tabelas novas.
// v1.6.0 (THEUS PARTY, retrocompatível): reset escopado do Watch Party
// (watch-admin action 'reset-watch-party', só com a chave do criador +
// confirmação exata; apaga transacionalmente só as tabelas watch_* e o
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
const SERVER_VERSION = '1.7.1';
// Reset escopado do Watch Party (v1.6.0, ampliado na v1.7.0): confirmação
// exata anti-acidente, além da chave do criador. Só estas tabelas são
// apagadas — FF Voice, THS Party e THS LUDO vivem em memória/protocolo e
// não têm tabela aqui.
const WATCH_RESET_CONFIRM = 'APAGAR-WATCH-PARTY';
const WATCH_TABLES = [
  'watch_accounts', 'watch_sessions', 'watch_friendships',
  'watch_follows', 'watch_profile_likes', 'watch_admin_state',
  // v1.7.0: estatísticas/presença, histórico, galeria, social, favoritos
  // e privacidade do perfil — tudo da conta Watch, apaga junto no reset.
  'watch_presence_sessions', 'watch_stats', 'watch_history_events',
  'watch_gallery', 'watch_social_links', 'watch_favorites',
  'watch_profile_settings', 'watch_video_likes',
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
// v1.7.0: convite pra home expira (sala que acabou some antes, pela
// filtragem de sala viva); presença autenticada grava checkpoint pra
// reinício do servidor não perder nem inflar o tempo conectado.
const INVITE_TTL_MS = envMs('INVITE_TTL_MS', 30 * 60_000);
const WATCH_PRESENCE_CHECKPOINT_MS = envMs('WATCH_PRESENCE_CHECKPOINT_MS', 60_000);
const WATCH_PRESENCE_GRACE_MS = envMs('WATCH_PRESENCE_GRACE_MS', 35_000);
const WATCH_GALLERY_MAX = 6;
const WATCH_GALLERY_MAX_CHARS = 160_000; // data URL; cabe no maxPayload de 256KB
const WATCH_GALLERY_MAX_BYTES = 120_000;
const WATCH_FAVORITES_MAX = 100;
const WATCH_HISTORY_RATE_LIMIT = 30;
const WATCH_HISTORY_RATE_WINDOW_MS = 10 * 60_000;
// Modos de entrada da sala (v1.7.0). Nearby: centro arredondado (~1km de
// grade) só na memória da sala, expira, nunca persiste nem sai pro cliente.
const ENTRY_MODES = ['public', 'invite-only', 'friends-only', 'nearby'];
const NEARBY_TTL_MS = envMs('NEARBY_TTL_MS', 4 * 60 * 60_000);
const NEARBY_DEFAULT_RADIUS_KM = 5;
const NEARBY_GRID_TOLERANCE_KM = 1.5; // erro da grade aproximada dos dois lados
const CHAT_IMAGE_MAX_CHARS = 100_000;
const CHAT_IMAGE_MAX_BYTES = 75_000;
const CHAT_MEDIA_RATE_LIMIT = 5;
const CHAT_MEDIA_RATE_WINDOW_MS = 60_000;
const GIF_HOSTS = ['media.tenor.com', 'tenor.com', 'c.tenor.com',
  'media.giphy.com', 'i.giphy.com', 'giphy.com'];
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
  // v1.7.0 — perfil/estatísticas reais por conta Watch. Conta nova nasce
  // zerada: nenhuma linha aqui até a pessoa usar de verdade.
  // Sessão de presença = conexão WS autenticada (register com session).
  // A linha nasce no register, recebe checkpoint periódico com o último
  // sinal de vida e fecha no disconnect; reinício perde no máx. o trecho
  // desde o checkpoint, nunca infla.
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_presence_sessions (
    id text PRIMARY KEY, account_id text NOT NULL,
    started_at bigint NOT NULL, ended_at bigint NOT NULL,
    duration_ms bigint NOT NULL DEFAULT 0,
    closed boolean NOT NULL DEFAULT false)`);
  await dbQuery(`CREATE INDEX IF NOT EXISTS watch_presence_account_idx
    ON watch_presence_sessions(account_id, started_at)`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_stats (
    account_id text PRIMARY KEY,
    largest_room_count int NOT NULL DEFAULT 0,
    rooms_joined int NOT NULL DEFAULT 0,
    updated_at bigint NOT NULL)`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_history_events (
    id text PRIMARY KEY, account_id text NOT NULL, client_event_id text,
    site_id text NOT NULL, site_name text, title text, url text,
    yt_id text, duration_sec int, views bigint, watched_sec int,
    ts bigint NOT NULL)`);
  await dbQuery(`CREATE INDEX IF NOT EXISTS watch_history_account_ts_idx
    ON watch_history_events(account_id, ts)`);
  await dbQuery(`CREATE UNIQUE INDEX IF NOT EXISTS watch_history_client_event_idx
    ON watch_history_events(account_id, client_event_id)
    WHERE client_event_id IS NOT NULL`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_gallery (
    id text PRIMARY KEY, account_id text NOT NULL, data_url text NOT NULL,
    created_at bigint NOT NULL, sort_order int NOT NULL DEFAULT 0)`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_social_links (
    account_id text NOT NULL, network text NOT NULL, url text NOT NULL,
    updated_at bigint NOT NULL, PRIMARY KEY (account_id, network))`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_favorites (
    account_id text NOT NULL, fav_key text NOT NULL, kind text NOT NULL,
    site_id text, site_name text, title text, url text, yt_id text,
    created_at bigint NOT NULL, PRIMARY KEY (account_id, fav_key))`);
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_profile_settings (
    account_id text PRIMARY KEY,
    hide_presence boolean NOT NULL DEFAULT false,
    restrict_invites boolean NOT NULL DEFAULT false,
    profile_visibility text NOT NULL DEFAULT 'public',
    updated_at bigint NOT NULL)`);
  // Privacidade por seção do perfil (stats/videos/gallery/social/...),
  // JSON {secao:'publico'|'amigos'|'privado'}; null = deriva da
  // profile_visibility. Coluna nova entra sem apagar nada que já existe.
  await dbQuery(`ALTER TABLE watch_profile_settings ADD COLUMN IF NOT EXISTS privacy_json text`);
  // Like do vídeo atual da sala: persistente por conta+vídeo, contagem
  // real entre contas. Fila/próximo vídeo já era sincronizado via game.
  await dbQuery(`CREATE TABLE IF NOT EXISTS watch_video_likes (
    account_id text NOT NULL, video_key text NOT NULL,
    yt_id text, url text, title text, site_id text,
    created_at bigint NOT NULL, PRIMARY KEY (account_id, video_key))`);
  await dbQuery(`CREATE INDEX IF NOT EXISTS watch_video_likes_key_idx
    ON watch_video_likes(video_key)`);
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
// v1.7.0: sessões de presença abertas (ws -> sessão), cache da maior sala
// (leitura imediata sem esperar o INSERT) e escritas Watch em andamento
// (o reset espera todas terminarem antes do DELETE, pra nenhuma escrita
// atrasada ressuscitar linha nas tabelas novas).
const presenceSessions = new Map();
const largestRoomCache = new Map();
const roomsJoinedCache = new Map();
const watchWritesInFlight = new Set();
function trackWatchWrite(promise) {
  const tracked = Promise.resolve(promise).finally(() => {
    watchWritesInFlight.delete(tracked);
  });
  watchWritesInFlight.add(tracked);
  return tracked;
}
async function awaitWatchWrites() {
  while (watchWritesInFlight.size) {
    await Promise.allSettled([...watchWritesInFlight]);
  }
}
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
// Reset escopado do Watch Party (v1.6.0/v1.7.0): apaga TODAS as linhas das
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

// ---------- modos de entrada da sala (v1.7.0) ----------
// public: lista + código pra qualquer um. invite-only: fora da lista,
// só entra quem tem convite pendente/aceito recente (sala privada de app
// antigo, sem entryMode explícito, mantém entrada pelo código/link como
// sempre foi). friends-only: só amigos do dono (lista só pra eles).
// nearby: só quem manda localização aproximada dentro do raio; a
// localização do cliente é arredondada, comparada e descartada — nunca
// guardada. O centro da sala também é arredondado, vive só na memória
// da sala, expira e nunca é enviado pro cliente.
function roomEntryMode(room) {
  return ENTRY_MODES.includes(room.entryMode) ? room.entryMode
    : (room.isPublic ? 'public' : 'invite-only');
}
// Alias seguro do app antigo, que chamava o modo de accessMode/mode com
// valores invite|friends|public|nearby. O protocolo documentado continua
// entryMode: invite-only|friends-only|public|nearby.
function normalizeEntryMode(raw) {
  const mode = clean(raw, 20).toLowerCase();
  if (ENTRY_MODES.includes(mode)) return mode;
  if (mode === 'invite' || mode === 'private' || mode === 'privada') return 'invite-only';
  if (mode === 'friends' || mode === 'amigos') return 'friends-only';
  if (mode === 'publico' || mode === 'público') return 'public';
  if (mode === 'perto' || mode === 'por-perto') return 'nearby';
  return null;
}
function entryModeFromMsg(msg) {
  if (!msg) return null;
  const raw = msg.entryMode != null ? msg.entryMode
    : (msg.accessMode != null ? msg.accessMode : msg.mode);
  return raw == null ? null : normalizeEntryMode(raw);
}
// Valor no vocabulário do app antigo, só como alias de leitura.
function accessModeOf(room) {
  const mode = roomEntryMode(room);
  return mode === 'invite-only' ? 'invite' : mode === 'friends-only' ? 'friends' : mode;
}
function roundApproxLocation(raw) {
  if (!raw || typeof raw !== 'object') return null;
  const lat = Number(raw.lat), lng = Number(raw.lng != null ? raw.lng : raw.lon);
  if (!Number.isFinite(lat) || !Number.isFinite(lng)) return null;
  if (lat < -90 || lat > 90 || lng < -180 || lng > 180) return null;
  if (lat === 0 && lng === 0) return null;
  const round2 = v => Math.round(v * 100) / 100; // grade ~1,1km
  return { lat: round2(lat), lng: round2(lng) };
}
function distanceKm(a, b) {
  const rad = d => d * Math.PI / 180;
  const dLat = rad(b.lat - a.lat), dLng = rad(b.lng - a.lng);
  const h = Math.sin(dLat / 2) ** 2 +
    Math.cos(rad(a.lat)) * Math.cos(rad(b.lat)) * Math.sin(dLng / 2) ** 2;
  return 6371 * 2 * Math.atan2(Math.sqrt(h), Math.sqrt(1 - h));
}
function nearbyActive(room) {
  return roomEntryMode(room) === 'nearby' && !!room.nearby &&
    room.nearby.expiresAt > now();
}
function nearbySummary(room, location) {
  if (roomEntryMode(room) !== 'nearby' || !room.nearby) return null;
  const summary = {
    radiusKm: room.nearby.radiusKm, expiresAt: room.nearby.expiresAt,
    expired: room.nearby.expiresAt <= now(),
  };
  if (location && !summary.expired) {
    summary.approxDistanceKm = Math.round(distanceKm(location, room.nearby.center));
  }
  return summary;
}
// ---------- Planeta/globo: país da sala (opt-in do dono) ----------
// Tabela compacta código,nome,lat,lon do CENTRO do país (1 casa decimal):
// é o único ponto que sai do servidor — agrupado por país, nunca a
// posição da pessoa nem o centro do nearby.
const GLOBE_COUNTRIES = new Map(
  ('BR,Brasil,-14.2,-51.9;IT,Itália,42.5,12.6;SD,Sudão,15.6,30.2;TD,Chade,15.4,18.7;IN,Índia,21.7,78.9;CN,China,35.8,104.2;RU,Rússia,61.5,96.0;US,Estados Unidos,39.5,-98.3;JP,Japão,36.2,138.2;FR,França,46.2,2.2;DE,Alemanha,51.2,10.4;GB,Reino Unido,54.5,-2.5;ES,Espanha,40.5,-3.8;PT,Portugal,39.4,-8.2;AR,Argentina,-36.5,-64.5;MX,México,23.6,-102.5;CA,Canadá,56.1,-106.3;AU,Austrália,-25.3,133.8;KR,Coreia do Sul,35.9,127.8;ID,Indonésia,-2.5,117.0;TR,Turquia,39.0,35.2;EG,Egito,26.8,30.8;NG,Nigéria,9.1,8.7;ZA,África do Sul,-30.6,22.9;CO,Colômbia,4.6,-74.3;CL,Chile,-35.7,-71.5;PE,Peru,-9.2,-75.0;VE,Venezuela,6.4,-66.6;EC,Equador,-1.8,-78.2;BO,Bolívia,-16.3,-63.6;PY,Paraguai,-23.4,-58.4;UY,Uruguai,-32.5,-55.8;UA,Ucrânia,48.4,31.2;PL,Polônia,51.9,19.1;NL,Países Baixos,52.1,5.3;BE,Bélgica,50.5,4.5;CH,Suíça,46.8,8.2;SE,Suécia,60.1,18.6;NO,Noruega,60.5,8.5;FI,Finlândia,61.9,25.8;GR,Grécia,39.1,21.8;SA,Arábia Saudita,23.9,45.1;AE,Emirados Árabes,23.4,53.9;TH,Tailândia,15.9,101.0;VN,Vietnã,14.1,108.3;PH,Filipinas,12.9,121.8;MY,Malásia,4.2,102.0;PK,Paquistão,30.4,69.3;BD,Bangladesh,23.7,90.4;IR,Irã,32.4,53.7;DZ,Argélia,28.0,1.7;MA,Marrocos,31.8,-7.1;LY,Líbia,26.3,17.2;ET,Etiópia,9.2,40.5;KE,Quênia,-0.0,37.9;AO,Angola,-11.2,17.9;MZ,Moçambique,-18.7,35.5;CD,RD Congo,-4.0,21.8;KZ,Cazaquistão,48.0,66.9;MN,Mongólia,46.9,103.8;NZ,Nova Zelândia,-40.9,174.9;GL,Groenlândia,71.7,-42.6;IS,Islândia,65.0,-19.0;CU,Cuba,21.5,-77.8;IE,Irlanda,53.1,-7.7;AT,Áustria,47.5,14.6;CZ,República Tcheca,49.8,15.5;RO,Romênia,45.9,25.0;HU,Hungria,47.2,19.5;DK,Dinamarca,56.3,9.5;MG,Madagascar,-18.8,46.9;NE,Níger,17.6,8.1;ML,Mali,17.6,-4.0;MR,Mauritânia,21.0,-10.9;TZ,Tanzânia,-6.4,34.9;NA,Namíbia,-23.0,18.5;BW,Botsuana,-22.3,24.7;ZM,Zâmbia,-13.1,27.9;ZW,Zimbábue,-19.0,29.1;MM,Mianmar,21.9,96.0;IQ,Iraque,33.2,43.7;AF,Afeganistão,33.9,67.7;UZ,Uzbequistão,41.4,64.6;TN,Tunísia,33.9,9.5;CM,Camarões,7.4,12.3;GH,Gana,8.0,-1.0;SN,Senegal,14.5,-14.4;IL,Israel,31.1,34.9;JO,Jordânia,30.6,36.2;SY,Síria,34.8,39.0;YE,Iêmen,15.6,48.5;OM,Omã,21.5,56.0;TW,Taiwan,23.7,121.0;GT,Guatemala,15.8,-90.2;CR,Costa Rica,9.8,-83.8;PA,Panamá,8.5,-80.8;DO,Rep. Dominicana,18.7,-70.2;HR,Croácia,45.1,15.2;RS,Sérvia,44.0,21.0;BG,Bulgária,42.7,25.5;CF,Rep. Centro-Africana,6.6,20.9;SS,Sudão do Sul,6.9,31.3;SO,Somália,5.2,46.2;GY,Guiana,4.9,-58.9;SR,Suriname,3.9,-56.0;PG,Papua-Nova Guiné,-6.3,144.0;LK,Sri Lanka,7.9,80.8;NP,Nepal,28.4,84.1;KH,Camboja,12.6,105.0;LA,Laos,19.9,102.5;BY,Belarus,53.7,27.9;EE,Estônia,58.6,25.0;LV,Letônia,56.9,24.6;LT,Lituânia,55.2,23.9;SK,Eslováquia,48.7,19.7;SI,Eslovênia,46.1,15.0;AQ,Antártida,-78.0,0.0').split(';').map(row => {
    const [code, name, lat, lng] = row.split(',');
    return [code, { code, name, lat: Number(lat), lng: Number(lng) }];
  }));
const normPlace = v => clean(v, 60).toLowerCase()
  .normalize('NFD').replace(/[\u0300-\u036f]/g, '');
function globeCountryFrom(raw) {
  if (!raw || typeof raw !== 'object') return null;
  const code = clean(raw.countryCode || raw.code, 4).toUpperCase();
  if (GLOBE_COUNTRIES.has(code)) return GLOBE_COUNTRIES.get(code);
  const name = normPlace(raw.country || raw.countryName);
  if (name) {
    for (const c of GLOBE_COUNTRIES.values()) {
      if (normPlace(c.name) === name) return c;
    }
  }
  // Derivação grosseira da localização aproximada já permitida: país de
  // centro mais perto (sem geocoding externo). Longe de qualquer centro
  // (oceano) não inventa país: devolve null e o app pede pra escolher.
  const loc = roundApproxLocation(raw.location || raw.approxLocation);
  if (loc) {
    let best = null, bestKm = Infinity;
    for (const c of GLOBE_COUNTRIES.values()) {
      const km = distanceKm(loc, c);
      if (km < bestKm) { bestKm = km; best = c; }
    }
    if (best && bestKm <= 2500) return best;
  }
  return null;
}
// Lê a configuração do Planeta de uma mensagem. Retorna
// {present:false} (não mexe), {globe:null} (desligou) ou
// {globe:{...}}; erro vira [code,message] igual ao applyEntryMode.
function globeSettingFromMsg(msg) {
  if (!msg) return { present: false };
  let raw = null;
  if (msg.globe != null) raw = msg.globe;
  else if (msg.showOnGlobe != null || msg.globeEnabled != null) {
    raw = { enabled: !!(msg.showOnGlobe != null ? msg.showOnGlobe : msg.globeEnabled),
      ...(msg.approxPlace || {}) };
  } else if (msg.approxPlace != null) raw = { enabled: true, ...msg.approxPlace };
  if (raw == null) return { present: false };
  if (raw === false || raw.enabled === false) return { globe: null };
  const country = globeCountryFrom(raw);
  if (!country) {
    return ['globe-country-required',
      'Pra mostrar no Planeta, escolhe o país da sala (só o país aparece, nunca seu endereço).'];
  }
  return { globe: {
    country: country.name, countryCode: country.code,
    // Cidade só se o dono escrever; texto limpo e curto, sem coordenada.
    city: clean(raw.city, 40) || null,
    lat: country.lat, lng: country.lng,
  } };
}
function approxPlaceOf(room) {
  if (!room.globe) return null;
  return { country: room.globe.country, countryCode: room.globe.countryCode,
    city: room.globe.city || null, lat: room.globe.lat, lng: room.globe.lng };
}
// Quem pode ver a sala NO GLOBO: gente conectada + permissão do dono +
// modo que permite listar. invite-only/nearby nunca (nem pro dono: a
// configuração fica guardada e volta a valer se o modo mudar).
function canListGlobeRoom(room, forUserId) {
  if (!room.globe || visibleCount(room) < 1) return false;
  const mode = roomEntryMode(room);
  if (mode === 'public') return true;
  if (mode === 'friends-only') {
    return room.adminId === forUserId || room.members.has(forUserId) ||
      isFriendOf(forUserId, room.adminId);
  }
  return false;
}
function hasInvitePass(userId, roomCode) {
  return (inviteHistory.get(userId) || []).some(i =>
    i.to === userId && i.roomCode === roomCode &&
    (i.status === 'sent' || i.status === 'offline' || i.status === 'accepted') &&
    inviteExpiresAt(i) > now());
}
function isFriendOf(userId, otherId) {
  const set = friendships.get(userId || '');
  if (set && set.has(otherId)) return true;
  const set2 = friendships.get(otherId || '');
  return !!(set2 && set2.has(userId));
}
// null = pode entrar; [code, message] = barrado pelo modo da sala.
function checkRoomEntry(user, room, msg) {
  if (room.members.has(user.userId) || room.adminId === user.userId ||
      user.isCreatorAdmin) return null;
  const mode = roomEntryMode(room);
  if (mode === 'public') return null;
  if (mode === 'invite-only') {
    if (room.legacyCodeJoin || hasInvitePass(user.userId, room.code)) return null;
    // Link de convite: código da sala + inviteCode que só dono/co-admin
    // veem (app monta o link; código sozinho não é convite neste modo).
    if (room.inviteCode && msg && clean(msg.inviteCode, 32) === room.inviteCode) return null;
    return ['entry-invite-only',
      'Esta sala é só pra convidados. Pede um convite pra quem está nela.'];
  }
  if (mode === 'friends-only') {
    if (isFriendOf(user.userId, room.adminId) ||
        hasInvitePass(user.userId, room.code)) return null;
    return ['entry-friends-only', 'Esta sala é só pra amigos do dono.'];
  }
  // nearby
  if (!nearbyActive(room)) {
    return ['nearby-expired',
      'A localização desta sala expirou. O dono precisa ativar o perto de novo.'];
  }
  const location = roundApproxLocation(msg && (msg.location || msg.approxLocation));
  if (!location) {
    return ['nearby-location-required',
      'Esta sala é pra quem está perto. Permite a localização aproximada pra entrar.'];
  }
  const dist = distanceKm(location, room.nearby.center);
  if (dist > room.nearby.radiusKm + NEARBY_GRID_TOLERANCE_KM) {
    return ['nearby-too-far',
      'Você está longe demais desta sala (raio de ' + room.nearby.radiusKm + ' km).'];
  }
  return null;
}
function canListRoom(room, forUserId, location) {
  if (visibleCount(room) < 1) return false;
  const mode = roomEntryMode(room);
  if (mode === 'public') return true;
  if (mode === 'invite-only') return false;
  if (room.adminId === forUserId || room.members.has(forUserId)) return true;
  if (mode === 'friends-only') return isFriendOf(forUserId, room.adminId);
  // nearby: só aparece pra quem consultou com localização aproximada
  // dentro do raio (broadcast sem localização não lista nearby).
  if (!nearbyActive(room) || !location) return false;
  return distanceKm(location, room.nearby.center) <=
    room.nearby.radiusKm + NEARBY_GRID_TOLERANCE_KM;
}
// Aplica modo novo (dono). Retorna [code,message] em erro, null se ok.
// Localização recebida aqui é a do dono ao criar/trocar pra nearby:
// arredonda, guarda só o centro arredondado na memória e descarta o resto.
function applyEntryMode(room, rawMode, msg) {
  const mode = normalizeEntryMode(rawMode);
  if (!mode) {
    return ['invalid-entry-mode', 'Modo de entrada inválido.'];
  }
  if (mode === 'nearby') {
    const location = roundApproxLocation(msg && (msg.location || msg.approxLocation));
    const radiusRaw = msg && (msg.nearbyRadiusKm != null ? msg.nearbyRadiusKm : msg.radiusKm);
    const radiusKm = Math.max(1, Math.min(25,
      parseInt(radiusRaw, 10) || (room.nearby ? room.nearby.radiusKm : NEARBY_DEFAULT_RADIUS_KM)));
    if (!location && !nearbyActive(room)) {
      return ['nearby-location-required',
        'Pra sala perto de você, permite a localização aproximada ao criar/trocar o modo.'];
    }
    room.nearby = {
      center: location || room.nearby.center,
      radiusKm, expiresAt: now() + NEARBY_TTL_MS,
    };
  } else {
    room.nearby = null;
  }
  room.entryMode = mode;
  room.isPublic = mode === 'public';
  room.legacyCodeJoin = false;
  return null;
}
function watchingView(room, forUserId) {
  if (!room.watch) return null;
  const viewer = users.get(forUserId || '');
  const cache = room.videoLikes;
  return {
    ...room.watch,
    likes: cache ? cache.count : (room.watch.likes || 0),
    youLiked: !!(cache && viewer && viewer.accountId &&
      cache.likers.has(viewer.accountId)),
  };
}

function roomView(room, forUserId) {
  return {
    code: room.code,
    name: room.name,
    description: room.description || '',
    icon: ROOM_ICONS.includes(room.icon) ? room.icon : 'cinema',
    isPublic: room.isPublic,
    entryMode: roomEntryMode(room), accessMode: accessModeOf(room),
    nearby: nearbySummary(room),
    globe: room.globe ? { enabled: true, ...approxPlaceOf(room) } : null,
    approxPlace: approxPlaceOf(room),
    limit: room.limit,
    adminId: room.adminId,
    ownerId: room.adminId,
    createdAt: room.createdAt,
    watching: watchingView(room, forUserId),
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
    // Token do link de convite: só quem pode convidar vê.
    inviteCode: (forUserId === room.adminId || room.coAdmins.has(forUserId))
      ? (room.inviteCode || null) : null,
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
function roomListItem(r, forUserId, approx) {
  return {
    code: r.code, name: r.name, limit: r.limit,
    description: r.description || '',
    icon: ROOM_ICONS.includes(r.icon) ? r.icon : 'cinema',
    isPublic: roomEntryMode(r) === 'public',
    entryMode: roomEntryMode(r), accessMode: accessModeOf(r),
    nearby: nearbySummary(r, approx),
    // Planeta: só quando o dono permitiu E o modo deixa este usuário ver
    // (invite/nearby nunca expõem lugar, mesmo na lista pública).
    approxPlace: canListGlobeRoom(r, forUserId) ? approxPlaceOf(r) : null,
    count: visibleCount(r),
    adminName: (users.get(r.adminId) || {}).name || '—',
    watching: watchingView(r, forUserId),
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
  };
}
function publicRoomsList(forUserId, location) {
  const approx = roundApproxLocation(location);
  return [...rooms.values()]
    .filter(r => canListRoom(r, forUserId, approx))
    .map(r => roomListItem(r, forUserId, approx))
    .sort((a, b) => b.count - a.count);
}
// Salas do Planeta pra este usuário + resumo agrupado por país (bolinha
// branca por país no app: salas e pessoas reais, sem sala sem bolinha).
function globeRoomsList(forUserId) {
  return [...rooms.values()]
    .filter(r => canListGlobeRoom(r, forUserId))
    .map(r => roomListItem(r, forUserId, null))
    .sort((a, b) => b.count - a.count);
}
function globeCountriesSummary(list) {
  const byCode = new Map();
  for (const r of list) {
    const place = r.approxPlace;
    if (!place) continue;
    const cur = byCode.get(place.countryCode) || {
      country: place.country, countryCode: place.countryCode,
      lat: place.lat, lng: place.lng, roomCount: 0, peopleCount: 0,
    };
    cur.roomCount += 1;
    cur.peopleCount += r.count | 0;
    byCode.set(place.countryCode, cur);
  }
  return [...byCode.values()].sort((a, b) => b.peopleCount - a.peopleCount);
}
function globeRoomsPayload(forUserId, requestId) {
  const list = globeRoomsList(forUserId);
  return { t: 'globe-rooms', requestId: requestId || null,
    rooms: list, countries: globeCountriesSummary(list) };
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
  for (const u of users.values()) if (u.ws) {
    send(u.ws, { t: 'public-rooms', rooms: publicRoomsList(u.userId) });
    send(u.ws, globeRoomsPayload(u.userId));
  }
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
  notifyInviteesOfRoom(code); // v1.7.0: sala esvaziou/mudou, home atualiza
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
        sendToUser(m.userId, {
          t: 'peer-joined', userId: user.userId, name: user.name,
          avatar: user.avatar || null, handle: user.handle || null,
          verified: isVerifiedUser(user), isCreator: isCreatorUser(user),
        });
      }
    }
  }
  broadcastRoom(room);
  broadcastPublicRooms();
  notifyFriendsPresence(user);
  notifyAdmins();
  // v1.7.0: maior sala participada de quem tem conta + convites da home
  // de quem foi convidado pra esta sala (contagem/membros mudaram).
  recordLargestRoom(room);
  if (!existing) recordRoomJoin(user);
  notifyInviteesOfRoom(room.code);
  ludoOnJoin(room, user);
}

function recordInvite(userId, invite) {
  const list = inviteHistory.get(userId) || [];
  list.unshift(invite);
  inviteHistory.set(userId, list.slice(0, MAX_INVITE_HISTORY));
}
// ---------- v1.7.0: presença/estatísticas da conta Watch ----------
// Tempo conectado = sessões WS autenticadas (register com session da
// conta). A linha nasce no register, o checkpoint grava o último sinal
// de vida (mensagem ou pong) e o fechamento credita no máximo até
// último sinal + graça curta — conexão morta sem fechar não infla, e
// reinício do servidor perde só o trecho desde o último checkpoint.
function startPresenceSession(user, ws) {
  if (!user.accountId || !accountsEnabled() || watchResetInProgress) return;
  const session = {
    id: 'pres_' + crypto.randomBytes(9).toString('hex'),
    accountId: user.accountId, userId: user.userId,
    startedAt: now(), lastSeenAt: now(), ws, insertPromise: null,
  };
  presenceSessions.set(ws, session);
  session.insertPromise = trackWatchWrite(dbQuery(
    `INSERT INTO watch_presence_sessions(id,account_id,started_at,ended_at,duration_ms,closed)
     VALUES($1,$2,$3,$3,0,false)`,
    [session.id, session.accountId, session.startedAt])
    .catch(e => console.error('presence insert', e.message)));
}
function touchPresence(ws) {
  const session = presenceSessions.get(ws);
  if (session) session.lastSeenAt = now();
}
function writePresenceRow(session, endedAt, closed) {
  const duration = Math.max(0, endedAt - session.startedAt);
  return trackWatchWrite((async () => {
    if (session.insertPromise) await session.insertPromise;
    await dbQuery(
      `UPDATE watch_presence_sessions SET ended_at=$1, duration_ms=$2, closed=$3
       WHERE id=$4`,
      [endedAt, duration, closed, session.id]);
  })().catch(e => console.error('presence update', e.message)));
}
function finalizePresenceSession(ws) {
  const session = presenceSessions.get(ws);
  if (!session) return;
  presenceSessions.delete(ws);
  // Reset em andamento: a linha está sendo apagada; não grava de volta.
  if (watchResetInProgress || !accountsEnabled()) return;
  const endedAt = Math.max(session.startedAt,
    Math.min(now(), session.lastSeenAt + WATCH_PRESENCE_GRACE_MS));
  writePresenceRow(session, endedAt, true);
}
const presenceCheckpointTimer = setInterval(() => {
  if (watchResetInProgress || !accountsEnabled()) return;
  for (const session of presenceSessions.values()) {
    writePresenceRow(session, Math.max(session.startedAt, session.lastSeenAt), false);
  }
}, Math.max(250, WATCH_PRESENCE_CHECKPOINT_MS));
if (presenceCheckpointTimer.unref) presenceCheckpointTimer.unref();
// Sessões abertas agora de uma conta (pra leitura somar o tempo vivo sem
// contar a linha de checkpoint em dobro).
function livePresenceSessions(accountId) {
  return [...presenceSessions.values()].filter(x => x.accountId === accountId);
}
// Maior sala participada: contagem visível máxima enquanto membro. O
// cache responde na hora; o banco guarda com GREATEST (nunca diminui).
function recordLargestRoom(room) {
  if (!accountsEnabled() || watchResetInProgress) return;
  const count = visibleCount(room);
  if (count < 1) return;
  for (const m of room.members.values()) {
    const u = users.get(m.userId);
    if (!u || !u.accountId) continue;
    const prev = largestRoomCache.get(u.accountId) || 0;
    if (count <= prev) continue;
    largestRoomCache.set(u.accountId, count);
    trackWatchWrite(dbQuery(
      `INSERT INTO watch_stats(account_id,largest_room_count,rooms_joined,updated_at)
       VALUES($1,$2,0,$3)
       ON CONFLICT(account_id) DO UPDATE SET
         largest_room_count=GREATEST(watch_stats.largest_room_count, EXCLUDED.largest_room_count),
         updated_at=EXCLUDED.updated_at`,
      [u.accountId, count, now()])
      .catch(e => console.error('largest room', e.message)));
  }
}
function recordRoomJoin(user) {
  if (!user.accountId || !accountsEnabled() || watchResetInProgress) return;
  roomsJoinedCache.set(user.accountId, (roomsJoinedCache.get(user.accountId) || 0) + 1);
  trackWatchWrite(dbQuery(
    `INSERT INTO watch_stats(account_id,largest_room_count,rooms_joined,updated_at)
     VALUES($1,0,1,$2)
     ON CONFLICT(account_id) DO UPDATE SET
       rooms_joined=watch_stats.rooms_joined+1, updated_at=EXCLUDED.updated_at`,
    [user.accountId, now()])
    .catch(e => console.error('rooms joined', e.message)));
}

// ---------- v1.7.0: convites pendentes reais pra home ----------
// Convite pendente = recebido, não respondido, não expirado, sala ainda
// existe COM gente visível conectada, convidado fora dela e não banido.
// Sala que esvaziou/foi fechada some da home na hora; se alguém voltar
// pra sala dentro da graça e o convite não expirou, ele reaparece.
function inviteExpiresAt(invite) {
  return invite.expiresAt || (invite.ts + INVITE_TTL_MS);
}
function pendingInviteView(invite, forUserId) {
  const room = rooms.get(invite.roomCode);
  if (!room || visibleCount(room) < 1) return null;
  if (room.members.has(forUserId) || room.banned.has(forUserId)) return null;
  if (globalBans.has(forUserId)) return null;
  const from = users.get(invite.from);
  const count = visibleCount(room);
  const members = [...room.members.values()]
    .filter(m => !m.invisible && isConnected(m.userId))
    // Ocultar presença vale também no cartão do convite (amigo vê).
    .filter(m => {
      const u = users.get(m.userId);
      if (!u || !u.prefs || !u.prefs.hidePresence) return true;
      if (m.userId === forUserId) return true;
      const set = friendships.get(forUserId || '');
      return !!(set && set.has(m.userId));
    })
    .sort((a, b) => (b.userId === room.adminId) - (a.userId === room.adminId) || a.joinedAt - b.joinedAt)
    .slice(0, 5)
    .map(m => {
      const u = users.get(m.userId);
      return {
        name: u ? u.name : m.name,
        avatar: u ? u.avatar : null,
        verified: u ? isVerifiedUser(u) : verifiedUsers.has(m.userId),
        isCreator: u ? isCreatorUser(u) : false,
        isOwner: m.userId === room.adminId,
      };
    });
  return {
    id: invite.id, from: invite.from, fromName: invite.fromName,
    fromAvatar: from ? from.avatar : null,
    fromHandle: from ? (from.handle || null) : null,
    fromVerified: from ? isVerifiedUser(from) : verifiedUsers.has(invite.from),
    to: invite.to, roomCode: room.code, roomName: room.name,
    description: room.description || '',
    icon: ROOM_ICONS.includes(room.icon) ? room.icon : 'cinema',
    isPublic: roomEntryMode(room) === 'public',
    entryMode: roomEntryMode(room), accessMode: accessModeOf(room),
    nearby: nearbySummary(room),
    limit: room.limit, count,
    members, extraMembers: Math.max(0, count - members.length),
    watching: room.watch || null,
    thumbnail: (room.watch && room.watch.thumb) || null,
    title: (room.watch && room.watch.title) || null,
    ts: invite.ts, expiresAt: inviteExpiresAt(invite), status: invite.status,
  };
}
function pendingInvitesFor(userId) {
  const t = now();
  const out = [];
  for (const invite of inviteHistory.get(userId) || []) {
    if (invite.to !== userId) continue;
    if (invite.status !== 'sent' && invite.status !== 'offline') continue;
    if (inviteExpiresAt(invite) <= t) { invite.status = 'expired'; continue; }
    const view = pendingInviteView(invite, userId);
    if (view) out.push(view);
  }
  return out.sort((a, b) => b.ts - a.ts);
}
function sendPendingInvites(userId) {
  const u = users.get(userId);
  if (u && u.ws) send(u.ws, { t: 'pending-invites', invites: pendingInvitesFor(userId) });
}
function notifyInviteesOfRoom(code) {
  const targets = new Set();
  for (const list of inviteHistory.values()) {
    for (const invite of list) {
      if (invite.roomCode === code &&
          (invite.status === 'sent' || invite.status === 'offline')) {
        targets.add(invite.to);
      }
    }
  }
  for (const userId of targets) sendPendingInvites(userId);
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
      // v1.7.0: estatísticas/histórico/galeria/social/favoritos/privacidade
      // da conta somem junto; sessão de presença aberta não grava de volta.
      for (const [sock, session] of [...presenceSessions.entries()]) {
        if (session.accountId === row.id) presenceSessions.delete(sock);
      }
      largestRoomCache.delete(row.id);
      roomsJoinedCache.delete(row.id);
      for (const room of rooms.values()) {
        if (room.videoLikes && room.videoLikes.likers.delete(row.id)) {
          room.videoLikes.count = Math.max(0, room.videoLikes.count - 1);
          if (room.watch) room.watch.likes = room.videoLikes.count;
        }
      }
      for (const table of ['watch_presence_sessions', 'watch_stats',
        'watch_history_events', 'watch_gallery', 'watch_social_links',
        'watch_favorites', 'watch_profile_settings', 'watch_video_likes']) {
        await dbQuery(`DELETE FROM ${table} WHERE account_id=$1`, [row.id]);
      }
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
      await trackWatchWrite(dbQuery('INSERT INTO watch_follows(follower,target) VALUES($1,$2) ON CONFLICT DO NOTHING',
        [meKey, target.key]));
    } else if (action === 'unfollow') {
      await trackWatchWrite(dbQuery('DELETE FROM watch_follows WHERE follower=$1 AND target=$2', [meKey, target.key]));
    } else if (action === 'like') {
      await trackWatchWrite(dbQuery('INSERT INTO watch_profile_likes(liker,target) VALUES($1,$2) ON CONFLICT DO NOTHING',
        [meKey, target.key]));
    } else if (action === 'unlike') {
      await trackWatchWrite(dbQuery('DELETE FROM watch_profile_likes WHERE liker=$1 AND target=$2', [meKey, target.key]));
    }
    const stats = await profileStats(meKey, target.key);
    return send(user.ws, { t: 'profile', action, ok: true, targetUserId: target.userId, stats });
  } catch (e) {
    console.error('handleProfile', action, e.message);
    return fail('server-error', 'Erro ao salvar no perfil. Tenta de novo em instantes.');
  }
}

// ---------- perfil completo da conta Watch (v1.7.0) ----------
// Protocolo ({t:'watch-profile', action, ...}):
//   get            {targetUserId?|targetHandle?, tzOffsetMinutes?}
//                  sem alvo = o próprio (exige conta). Outro: prévia
//                  amigo/não-amigo respeitando ocultar presença e
//                  profileVisibility (public|friends|private).
//   stats          {targetUserId?, tzOffsetMinutes?} só as estatísticas
//                  (mesma regra de privacidade do get).
//   update         {bio?, social?:{rede:url|null}, profileVisibility?,
//                  privacy?:{stats|videos|keywords|interests|gallery|
//                  friends|social:'publico'|'amigos'|'privado'},
//                  hidePresence?, restrictInvites?} só a própria conta.
//                  privacy por seção é imposto no get/stats; sem ela,
//                  as seções derivam de profileVisibility.
//   gallery-add    {dataUrl} / gallery-remove {photoId} (máx. 6 fotos)
//   record-history {history:{siteId?|url?, title?, ytId?, durationSec?,
//                  views?, watchedSec?, clientEventId?}}
//   favorite       {favorite:{kind:'site'|'video', siteId?|url?, title?,
//                  ytId?}} / unfavorite {key} ou {favorite:{...}}
// Resposta: {t:'watch-profile', action, ok:true, profile|stats|event|
// gallery|favorites} ou {ok:false, code, message} — nada inventado:
// conta nova volta zerada, sem banco/convidado volta erro honesto.
// profile: {userId, name, handle, avatar, photo, bio, createdAt/joinedAt,
//   preview, visibility, privacy, presence, online, gallery:[{id,dataUrl,
//   src,createdAt,ts}], social:{rede:url}, stats:{totalConnectedMs,
//   totalTimeMs, longestSessionMs, largestRoomCount, biggestRoom,
//   friendsCount, friends, followers, following, profileLikes, likes,
//   historyCount, watchedSec, favoritesCount, likedVideosCount, bySite,
//   periods:{day,month,year,all}, usageByDay:{'AAAA-MM-DD':ms}}|null,
//   history:[{id,siteId,siteName,title,url,ytId,thumb,durationSec,views,
//   watchedSec,ts,type}], favorites:[{key,kind,siteId,siteName,title,url,
//   ytId,thumb,createdAt,ts,type}], likedVideos:[...]}
// Aliases seguros do app antigo (não são o protocolo novo): update
// {profile:{bio,social,privacy}} (social com @ vira URL oficial; gallery/
// photo dentro de profile são ignorados — galeria é gallery-add/remove),
// record-history {item|items:[...]}, favorite {item}, gallery-add {src},
// gallery-remove {id}.
const WATCH_SITES = [
  { id: 'youtube', name: 'YouTube', hosts: ['youtube.com', 'youtu.be'] },
  { id: 'x', name: 'X', hosts: ['x.com', 'twitter.com'] },
  { id: 'soundcloud', name: 'SoundCloud', hosts: ['soundcloud.com'] },
  { id: 'netflix', name: 'Netflix', hosts: ['netflix.com'] },
  { id: 'prime', name: 'Prime Video', hosts: ['primevideo.com', 'amazon.com', 'amazon.com.br'] },
  { id: 'disney', name: 'Disney+', hosts: ['disneyplus.com'] },
  { id: 'max', name: 'Max', hosts: ['max.com', 'hbomax.com'] },
  { id: 'crunchyroll', name: 'Crunchyroll', hosts: ['crunchyroll.com'] },
  { id: 'pluto', name: 'Pluto TV', hosts: ['pluto.tv'] },
  { id: 'twitch', name: 'Twitch', hosts: ['twitch.tv'] },
  { id: 'drive', name: 'Drive', hosts: ['drive.google.com'] },
];
const WATCH_SOCIAL_NETWORKS = {
  instagram: ['instagram.com'],
  youtube: ['youtube.com', 'youtu.be'],
  tiktok: ['tiktok.com'],
  x: ['x.com', 'twitter.com'],
  facebook: ['facebook.com', 'fb.watch'],
  twitch: ['twitch.tv'],
  soundcloud: ['soundcloud.com'],
  github: ['github.com'],
  discord: ['discord.com', 'discord.gg'],
  whatsapp: ['wa.me'],
};
const PROFILE_VISIBILITIES = ['public', 'friends', 'private'];
const PROFILE_PRIVACY_SECTIONS = ['stats', 'videos', 'keywords', 'interests',
  'gallery', 'friends', 'social'];
// Sem privacy por seção guardada, deriva da visibilidade geral — os
// padrões batem com os do app (público: galeria/social/stats abertos,
// vídeos só pra amigos; amigos: tudo pra amigos; privado: só o dono).
function derivedProfilePrivacy(visibility) {
  if (visibility === 'private') {
    return Object.fromEntries(PROFILE_PRIVACY_SECTIONS.map(s => [s, 'privado']));
  }
  if (visibility === 'friends') {
    return Object.fromEntries(PROFILE_PRIVACY_SECTIONS.map(s => [s, 'amigos']));
  }
  return { stats: 'publico', videos: 'amigos', keywords: 'amigos',
    interests: 'amigos', gallery: 'publico', friends: 'publico', social: 'publico' };
}
// Valida privacy parcial ou completa; devolve só as seções informadas,
// normalizadas pra publico|amigos|privado (aceita public|friends|private).
function normalizeProfilePrivacy(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return { ok: false, code: 'invalid-privacy', message: 'Privacidade do perfil inválida.' };
  }
  const map = { publico: 'publico', 'público': 'publico', public: 'publico',
    amigos: 'amigos', friends: 'amigos', privado: 'privado', private: 'privado' };
  const privacy = {};
  for (const [section, value] of Object.entries(raw)) {
    if (!PROFILE_PRIVACY_SECTIONS.includes(section)) {
      return { ok: false, code: 'invalid-privacy',
        message: 'Seção de privacidade desconhecida: ' + clean(section, 24) + '.' };
    }
    const normalized = map[clean(value, 16).toLowerCase()];
    if (!normalized) {
      return { ok: false, code: 'invalid-privacy',
        message: 'Privacidade inválida (publico, amigos ou privado).' };
    }
    privacy[section] = normalized;
  }
  return { ok: true, privacy };
}
function parseStoredPrivacy(text) {
  if (!text) return null;
  try {
    const parsed = typeof text === 'string' ? JSON.parse(text) : text;
    const normalized = normalizeProfilePrivacy(parsed);
    return normalized.ok && Object.keys(normalized.privacy).length
      ? normalized.privacy : null;
  } catch (_) { return null; }
}
function hostMatches(host, allowed) {
  return host === allowed || host.endsWith('.' + allowed);
}
function parseHttpsUrl(raw) {
  const text = clean(raw, 500);
  if (!text) return null;
  let url;
  try { url = new URL(text); } catch (_) { return null; }
  if (url.protocol !== 'https:' || url.username || url.password) return null;
  if (url.port && url.port !== '443') return null;
  const host = url.hostname.toLowerCase();
  if (!/^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$/.test(host)) return null;
  if (host === 'localhost' || /^\d+\.\d+\.\d+\.\d+$/.test(host)) return null;
  return url;
}
function youtubeIdFromUrl(url) {
  if (!url) return null;
  const host = url.hostname.toLowerCase();
  let id = null;
  if (hostMatches(host, 'youtu.be')) id = url.pathname.split('/')[1];
  else if (hostMatches(host, 'youtube.com')) {
    id = url.searchParams.get('v');
    if (!id) {
      const parts = url.pathname.split('/').filter(Boolean);
      if (['shorts', 'embed', 'live', 'v'].includes(parts[0])) id = parts[1];
    }
  }
  return id && /^[A-Za-z0-9_-]{6,20}$/.test(id) ? id : null;
}
// Valida um item assistido/favorito reportado pelo app: site da grade ou
// host https válido, YouTube com id real, números só dentro do plausível
// (duração/views vêm do player real do app; absurdo é recusado, não
// cortado em silêncio fingindo que era aquilo).
function validateWatchItem(raw) {
  const fail = (code, message) => ({ ok: false, code, message });
  if (!raw || typeof raw !== 'object') return fail('invalid-item', 'Item inválido.');
  let ytId = clean(raw.ytId || raw.videoId, 24) || null;
  if (ytId && !/^[A-Za-z0-9_-]{6,20}$/.test(ytId)) {
    return fail('invalid-youtube-id', 'ID do vídeo do YouTube inválido.');
  }
  let url = null;
  if (raw.url != null && String(raw.url).trim().length > 500) {
    return fail('invalid-url', 'Link longo demais.');
  }
  if (raw.url != null && String(raw.url).trim() !== '') {
    url = parseHttpsUrl(raw.url);
    if (!url) return fail('invalid-url', 'Link inválido: precisa ser https de um site de verdade.');
  }
  if (!ytId && url) ytId = youtubeIdFromUrl(url);
  const siteIdRaw = clean(raw.siteId || raw.site, 40).toLowerCase();
  let site = null;
  if (siteIdRaw) {
    site = WATCH_SITES.find(x => x.id === siteIdRaw) || null;
    if (!site) return fail('invalid-site', 'Site fora da grade. Use um site da grade ou mande o link https.');
    if (url && !site.hosts.some(h => hostMatches(url.hostname.toLowerCase(), h))) {
      return fail('site-url-mismatch', 'O link não é do site informado.');
    }
  } else if (ytId) {
    site = WATCH_SITES[0];
  } else if (url) {
    const host = url.hostname.toLowerCase();
    site = WATCH_SITES.find(x => x.hosts.some(h => hostMatches(host, h))) ||
      { id: host, name: host, hosts: [host] };
  } else {
    return fail('invalid-site', 'Informe o site da grade ou o link https do que assistiu.');
  }
  if (site.id === 'youtube' && ytId) {
    url = new URL('https://www.youtube.com/watch?v=' + ytId);
  }
  const num = (value, max, code, message) => {
    if (value == null || value === '') return { value: null };
    const n = Number(value);
    if (!Number.isFinite(n) || n < 0 || n > max) return { error: fail(code, message) };
    return { value: Math.floor(n) };
  };
  const duration = num(raw.durationSec, 86_400, 'invalid-duration', 'Duração absurda recusada.');
  if (duration.error) return duration.error;
  if (duration.value === 0) return fail('invalid-duration', 'Duração precisa ser maior que zero.');
  const views = num(raw.views, 20_000_000_000, 'invalid-views', 'Número de visualizações absurdo recusado.');
  if (views.error) return views.error;
  const watched = num(raw.watchedSec, 86_400, 'invalid-watched', 'Tempo assistido absurdo recusado.');
  if (watched.error) return watched.error;
  if (watched.value != null && duration.value != null && watched.value > duration.value + 120) {
    return fail('invalid-watched', 'Tempo assistido maior que a duração do vídeo.');
  }
  return {
    ok: true,
    item: {
      siteId: site.id,
      siteName: clean(raw.siteName, 40) || site.name,
      title: clean(raw.title, 120) || site.name,
      url: url ? url.toString() : null,
      ytId: ytId || null,
      thumb: ytId ? 'https://i.ytimg.com/vi/' + ytId + '/hqdefault.jpg' : null,
      durationSec: duration.value, views: views.value, watchedSec: watched.value,
    },
  };
}
function validateSocialLinks(rawSocial) {
  const fail = message => ({ ok: false, code: 'invalid-social', message });
  if (!rawSocial || typeof rawSocial !== 'object' || Array.isArray(rawSocial)) {
    return fail('Redes sociais inválidas.');
  }
  const entries = Object.entries(rawSocial);
  if (entries.length > Object.keys(WATCH_SOCIAL_NETWORKS).length) {
    return fail('Redes sociais demais.');
  }
  const cleanLinks = {};
  for (const [networkRaw, value] of entries) {
    const network = clean(networkRaw, 20).toLowerCase();
    const hosts = WATCH_SOCIAL_NETWORKS[network];
    if (!hosts) return fail('Rede social não suportada: ' + network + '.');
    if (value === null || String(value).trim() === '') { cleanLinks[network] = null; continue; }
    const url = parseHttpsUrl(value);
    if (!url || clean(value, 300).length !== String(value).trim().length ||
        !hosts.some(h => hostMatches(url.hostname.toLowerCase(), h))) {
      return fail('Link de ' + network + ' inválido: precisa ser https do site oficial da rede.');
    }
    cleanLinks[network] = url.toString();
  }
  return { ok: true, links: cleanLinks };
}
// Alias do app antigo: social vinha com @usuário (e rede 'site', que o
// servidor não guarda). Converte @ válido pra URL oficial da rede e
// descarta o que não dá pra validar — nunca guarda link inventado.
const SOCIAL_HANDLE_BASES = {
  instagram: 'https://www.instagram.com/', youtube: 'https://www.youtube.com/@',
  tiktok: 'https://www.tiktok.com/@', x: 'https://x.com/',
  facebook: 'https://www.facebook.com/', twitch: 'https://www.twitch.tv/',
  soundcloud: 'https://soundcloud.com/', github: 'https://github.com/',
};
function normalizeLegacySocial(rawSocial) {
  if (!rawSocial || typeof rawSocial !== 'object' || Array.isArray(rawSocial)) return null;
  const out = {};
  for (const [networkRaw, value] of Object.entries(rawSocial)) {
    const network = clean(networkRaw, 20).toLowerCase();
    if (!WATCH_SOCIAL_NETWORKS[network]) continue; // ex.: 'site' fica só no celular
    if (value === null || String(value).trim() === '') { out[network] = null; continue; }
    const text = String(value).trim();
    if (/^https:\/\//i.test(text)) { out[network] = text; continue; }
    const handle = text.replace(/^@/, '');
    const base = SOCIAL_HANDLE_BASES[network];
    if (base && /^[A-Za-z0-9_.-]{1,60}$/.test(handle)) out[network] = base + handle;
    // Sem base segura (discord/whatsapp com usuário solto): não inventa link.
  }
  return out;
}
function validateGalleryPhoto(raw, maxChars, maxBytes, allowGif) {
  const fail = message => ({ ok: false, code: 'invalid-photo', message });
  const text = typeof raw === 'string' ? raw.trim() : '';
  if (!text || text.length > (maxChars || WATCH_GALLERY_MAX_CHARS)) {
    return fail('Foto grande demais. Manda uma foto menor (a galeria guarda foto leve).');
  }
  const match = /^data:image\/(jpeg|png|webp|gif);base64,([A-Za-z0-9+/]+={0,2})$/.exec(text);
  if (!match || match[2].length % 4 !== 0 || (match[1] === 'gif' && !allowGif)) {
    return fail(allowGif
      ? 'Imagem inválida: precisa ser JPEG, PNG, WebP ou GIF em data URL.'
      : 'Foto inválida: precisa ser JPEG, PNG ou WebP em data URL.');
  }
  let buf;
  try { buf = Buffer.from(match[2], 'base64'); } catch (_) { return fail('Foto inválida.'); }
  if (!buf.length || buf.length > (maxBytes || WATCH_GALLERY_MAX_BYTES)) {
    return fail('Foto grande demais. Manda uma foto menor (a galeria guarda foto leve).');
  }
  const mime = match[1];
  const magicOk =
    (mime === 'jpeg' && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) ||
    (mime === 'png' && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) ||
    (mime === 'webp' && buf.toString('ascii', 0, 4) === 'RIFF' && buf.toString('ascii', 8, 12) === 'WEBP') ||
    (mime === 'gif' && /^GIF8[79]a$/.test(buf.toString('ascii', 0, 6)));
  if (!magicOk) return fail('A foto não é do tipo informado (JPEG/PNG/WebP' + (allowGif ? '/GIF' : '') + ').');
  // Recodifica canônico: o que fica guardado é exatamente os bytes válidos.
  return { ok: true, dataUrl: 'data:image/' + mime + ';base64,' + buf.toString('base64') };
}
function tzOffsetValue(tzOffsetMinutes) {
  // tzOffsetMinutes = minutos a leste de UTC (Brasília: -180).
  return Number.isInteger(tzOffsetMinutes) &&
    tzOffsetMinutes >= -720 && tzOffsetMinutes <= 840 ? tzOffsetMinutes : -180;
}
function periodStarts(tzOffsetMinutes, at) {
  // Os cortes dia/mês/ano são no relógio de quem está vendo o perfil.
  const offset = tzOffsetValue(tzOffsetMinutes);
  const shifted = new Date(at + offset * 60_000);
  const y = shifted.getUTCFullYear(), m = shifted.getUTCMonth(), d = shifted.getUTCDate();
  const back = ms => ms - offset * 60_000;
  return {
    day: back(Date.UTC(y, m, d)),
    month: back(Date.UTC(y, m, 1)),
    year: back(Date.UTC(y, 0, 1)),
  };
}
async function computeWatchStats(accountId, viewer, tzOffsetMinutes) {
  const at = now();
  const starts = periodStarts(tzOffsetMinutes, at);
  const live = livePresenceSessions(accountId);
  const liveIds = live.map(x => x.id);
  const notLive = liveIds.length
    ? ' AND id NOT IN (' + liveIds.map((_, i) => '$' + (i + 2)).join(',') + ')' : '';
  const agg = (await dbQuery(
    `SELECT COALESCE(SUM(duration_ms),0) AS total_ms,
            COALESCE(MAX(duration_ms),0) AS longest_ms, COUNT(*) AS c
     FROM watch_presence_sessions WHERE account_id=$1` + notLive,
    [accountId, ...liveIds])).rows[0] || {};
  let totalConnectedMs = Number(agg.total_ms) || 0;
  let longestSessionMs = Number(agg.longest_ms) || 0;
  let currentSessionMs = 0;
  for (const session of live) {
    const dur = Math.max(0,
      Math.min(at, session.lastSeenAt + WATCH_PRESENCE_GRACE_MS) - session.startedAt);
    totalConnectedMs += dur;
    longestSessionMs = Math.max(longestSessionMs, dur);
    currentSessionMs = Math.max(currentSessionMs, dur);
  }
  const statsRow = (await dbQuery(
    'SELECT largest_room_count, rooms_joined FROM watch_stats WHERE account_id=$1',
    [accountId])).rows[0] || {};
  const histAgg = (await dbQuery(
    `SELECT COUNT(*) AS c, COALESCE(SUM(watched_sec),0) AS watched
     FROM watch_history_events WHERE account_id=$1`, [accountId])).rows[0] || {};
  const bySiteRows = (await dbQuery(
    `SELECT site_id, site_name, COUNT(*) AS c,
            COALESCE(SUM(watched_sec),0) AS watched, MAX(ts) AS last_ts
     FROM watch_history_events WHERE account_id=$1
     GROUP BY site_id, site_name ORDER BY c DESC LIMIT 20`, [accountId])).rows;
  const favAgg = (await dbQuery(
    'SELECT COUNT(*) AS c FROM watch_favorites WHERE account_id=$1',
    [accountId])).rows[0] || {};
  const likedAgg = (await dbQuery(
    'SELECT COUNT(*) AS c FROM watch_video_likes WHERE account_id=$1',
    [accountId])).rows[0] || {};
  // Amigos: união banco + memória (amizade com convidado vive na memória).
  const friendIds = new Set(friendships.get(accountId) || []);
  const friendRows = (await dbQuery(
    'SELECT a, b FROM watch_friendships WHERE a=$1 OR b=$1', [accountId])).rows;
  for (const row of friendRows) friendIds.add(row.a === accountId ? row.b : row.a);
  friendIds.delete(accountId);
  const social = await profileStats(identityKeyOf(viewer), 'acc:' + accountId);
  // Períodos de eventos datados reais: presença por sobreposição de
  // intervalo, histórico por ts do evento (relógio do servidor).
  const presenceRows = (await dbQuery(
    `SELECT started_at, ended_at FROM watch_presence_sessions
     WHERE account_id=$1` +
      (liveIds.length
        ? ' AND id NOT IN (' + liveIds.map((_, i) => '$' + (i + 2)).join(',') + ')' : ''),
    [accountId, ...liveIds])).rows;
  const intervals = presenceRows.map(r => [Number(r.started_at), Number(r.ended_at)]);
  for (const session of live) {
    intervals.push([session.startedAt,
      Math.min(at, session.lastSeenAt + WATCH_PRESENCE_GRACE_MS)]);
  }
  const historyRows = (await dbQuery(
    'SELECT ts, watched_sec, site_id FROM watch_history_events WHERE account_id=$1 AND ts>=$2',
    [accountId, starts.year])).rows;
  const periodOf = start => {
    let connectedMs = 0;
    for (const [s0, e0] of intervals) {
      connectedMs += Math.max(0, Math.min(e0, at) - Math.max(s0, start));
    }
    let historyCount = 0, watchedSec = 0;
    const siteCounts = new Map();
    for (const row of historyRows) {
      if (Number(row.ts) < start) continue;
      historyCount += 1;
      watchedSec += Number(row.watched_sec) || 0;
      siteCounts.set(row.site_id, (siteCounts.get(row.site_id) || 0) + 1);
    }
    return {
      connectedMs, connectedSec: Math.floor(connectedMs / 1000),
      historyCount, watchedSec,
      bySite: [...siteCounts.entries()]
        .map(([siteId, count]) => ({ siteId, count }))
        .sort((a, b) => b.count - a.count),
    };
  };
  const historyCount = parseInt(histAgg.c, 10) || 0;
  const watchedSec = Number(histAgg.watched) || 0;
  const largestRoomCount = Math.max(Number(statsRow.largest_room_count) || 0,
    largestRoomCache.get(accountId) || 0);
  // Uso por dia real (gráfico Dia/Mês/Ano do app): cada intervalo de
  // presença é repartido nos dias do relógio de quem vê o perfil.
  const offsetMs = tzOffsetValue(tzOffsetMinutes) * 60_000;
  const usageByDay = {};
  for (const [s0, e0] of intervals) {
    let cursor = Math.min(s0, at);
    const end = Math.min(Math.max(e0, s0), at);
    for (let guard = 0; cursor < end && guard < 3660; guard++) {
      const shifted = new Date(cursor + offsetMs);
      const dayStart = Date.UTC(shifted.getUTCFullYear(), shifted.getUTCMonth(),
        shifted.getUTCDate()) - offsetMs;
      const sliceEnd = Math.min(end, dayStart + 86_400_000);
      if (sliceEnd > cursor) {
        const key = shifted.getUTCFullYear() + '-' +
          String(shifted.getUTCMonth() + 1).padStart(2, '0') + '-' +
          String(shifted.getUTCDate()).padStart(2, '0');
        usageByDay[key] = (usageByDay[key] || 0) + (sliceEnd - cursor);
      }
      cursor = Math.max(sliceEnd, cursor + 1);
    }
  }
  return {
    totalConnectedMs, totalConnectedSec: Math.floor(totalConnectedMs / 1000),
    // Aliases no vocabulário que o app consome (mesmos números reais).
    totalTimeMs: totalConnectedMs,
    longestSessionMs, longestSessionSec: Math.floor(longestSessionMs / 1000),
    currentSessionMs,
    sessionsCount: (parseInt(agg.c, 10) || 0) + live.length,
    largestRoomCount, biggestRoom: largestRoomCount,
    roomsJoined: Math.max(Number(statsRow.rooms_joined) || 0,
      roomsJoinedCache.get(accountId) || 0),
    friendsCount: friendIds.size, friends: friendIds.size,
    followers: social.followers, following: social.following,
    profileLikes: social.likes, likes: social.likes,
    isFollowing: social.isFollowing, liked: social.liked,
    usageByDay,
    historyCount, watchedSec,
    favoritesCount: parseInt(favAgg.c, 10) || 0,
    likedVideosCount: parseInt(likedAgg.c, 10) || 0,
    bySite: bySiteRows.map(r => ({
      siteId: r.site_id, siteName: r.site_name || r.site_id,
      count: parseInt(r.c, 10) || 0, watchedSec: Number(r.watched) || 0,
      lastTs: Number(r.last_ts) || null,
    })),
    periods: {
      day: periodOf(starts.day), month: periodOf(starts.month),
      year: periodOf(starts.year),
      all: {
        connectedMs: totalConnectedMs,
        connectedSec: Math.floor(totalConnectedMs / 1000),
        historyCount, watchedSec,
        bySite: bySiteRows.map(r => ({ siteId: r.site_id, count: parseInt(r.c, 10) || 0 })),
      },
    },
  };
}
async function loadWatchSettings(accountId) {
  const fallback = { hidePresence: false, restrictInvites: false, profileVisibility: 'public', privacy: null };
  if (!accountsEnabled() || !accountId) return fallback;
  try {
    const row = (await dbQuery(
      'SELECT * FROM watch_profile_settings WHERE account_id=$1', [accountId])).rows[0];
    if (!row) return fallback;
    return {
      hidePresence: !!row.hide_presence,
      restrictInvites: !!row.restrict_invites,
      profileVisibility: PROFILE_VISIBILITIES.includes(row.profile_visibility)
        ? row.profile_visibility : 'public',
      privacy: parseStoredPrivacy(row.privacy_json),
    };
  } catch (e) { console.error('loadWatchSettings', e.message); return fallback; }
}
function persistWatchSettings(user) {
  if (!user.accountId || !accountsEnabled() || watchResetInProgress) return Promise.resolve();
  const prefs = user.prefs || {};
  return trackWatchWrite(dbQuery(
    `INSERT INTO watch_profile_settings(account_id,hide_presence,restrict_invites,profile_visibility,privacy_json,updated_at)
     VALUES($1,$2,$3,$4,$5,$6)
     ON CONFLICT(account_id) DO UPDATE SET hide_presence=EXCLUDED.hide_presence,
       restrict_invites=EXCLUDED.restrict_invites,
       profile_visibility=EXCLUDED.profile_visibility,
       privacy_json=EXCLUDED.privacy_json, updated_at=EXCLUDED.updated_at`,
    [user.accountId, !!prefs.hidePresence, !!prefs.restrictInvites,
     PROFILE_VISIBILITIES.includes(user.profileVisibility) ? user.profileVisibility : 'public',
     user.profilePrivacy ? JSON.stringify(user.profilePrivacy) : null,
     now()])
    .catch(e => console.error('persistWatchSettings', e.message)));
}
async function areFriends(viewer, accountId) {
  if (viewer.userId === accountId || viewer.accountId === accountId) return false;
  const set = friendships.get(viewer.userId);
  if (set && set.has(accountId)) return true;
  if (viewer.accountId) {
    const set2 = friendships.get(viewer.accountId);
    if (set2 && set2.has(accountId)) return true;
  }
  if (!accountsEnabled()) return false;
  const ids = [viewer.userId, viewer.accountId].filter(Boolean);
  for (const id of ids) {
    const [x, y] = [id, accountId].sort();
    const r = await dbQuery('SELECT 1 FROM watch_friendships WHERE a=$1 AND b=$2', [x, y]);
    if (r.rows.length) return true;
  }
  return false;
}
function historyEventView(row) {
  return {
    id: row.id, siteId: row.site_id, siteName: row.site_name || row.site_id,
    title: row.title || row.site_name || row.site_id, url: row.url || null,
    ytId: row.yt_id || null,
    thumb: row.yt_id ? 'https://i.ytimg.com/vi/' + row.yt_id + '/hqdefault.jpg' : null,
    durationSec: row.duration_sec == null ? null : Number(row.duration_sec),
    views: row.views == null ? null : Number(row.views),
    watchedSec: row.watched_sec == null ? null : Number(row.watched_sec),
    ts: Number(row.ts), type: row.yt_id ? 'yt' : 'page',
  };
}
function favoriteView(row) {
  return {
    key: row.fav_key, kind: row.kind, siteId: row.site_id,
    siteName: row.site_name || row.site_id, title: row.title || row.site_name || row.site_id,
    url: row.url || null, ytId: row.yt_id || null,
    thumb: row.yt_id ? 'https://i.ytimg.com/vi/' + row.yt_id + '/hqdefault.jpg' : null,
    createdAt: Number(row.created_at), ts: Number(row.created_at),
    type: row.yt_id ? 'yt' : 'page',
  };
}
// Galeria no shape documentado + alias src/ts que o app consome.
function galleryView(rows) {
  return rows.map(r => ({
    id: r.id, dataUrl: r.data_url, src: r.data_url,
    createdAt: Number(r.created_at), ts: Number(r.created_at),
  }));
}
function photoFromAvatar(avatar) {
  if (typeof avatar !== 'string' || !avatar.startsWith('{')) return null;
  try {
    const parsed = JSON.parse(avatar);
    return typeof parsed.p === 'string' && parsed.p.startsWith('data:image/')
      ? parsed.p : null;
  } catch (_) { return null; }
}
async function buildWatchProfile(viewer, msg) {
  const targetUserId = clean(msg.targetUserId, 64);
  const targetHandle = clean(msg.targetHandle, 20).toLowerCase().replace(/^@/, '');
  let accountId = null, row = null, targetUser = null;
  if (!targetUserId && !targetHandle) {
    if (!viewer.accountId) {
      return { error: ['account-required', 'Entre na sua conta pra ver seu perfil completo.'] };
    }
    accountId = viewer.accountId;
  } else if (targetHandle) {
    if (!accountsEnabled()) return { error: ['no-database', 'Contas ainda não foram ligadas neste servidor.'] };
    row = (await dbQuery('SELECT * FROM watch_accounts WHERE handle=$1', [targetHandle])).rows[0] || null;
    if (!row) return { error: ['target-not-found', 'Pessoa não encontrada.'] };
    accountId = row.id;
  } else {
    targetUser = users.get(targetUserId) || null;
    if (targetUser && targetUser.accountId) accountId = targetUser.accountId;
    else if (targetUserId.startsWith('acc_')) accountId = targetUserId;
    else if (targetUser) {
      // Convidado sem conta: prévia básica real, sem estatística inventada.
      const hide = !!(targetUser.prefs && targetUser.prefs.hidePresence) &&
        targetUser.userId !== viewer.userId &&
        !(friendships.get(viewer.userId) || new Set()).has(targetUser.userId);
      return {
        profile: {
          userId: targetUser.userId, account: false, name: targetUser.name,
          handle: null, avatar: targetUser.avatar || null,
          verified: isVerifiedUser(targetUser), isCreator: isCreatorUser(targetUser),
          bio: targetUser.bio || '', joinedAt: null, createdAt: null,
          photo: photoFromAvatar(targetUser.avatar),
          isSelf: targetUser.userId === viewer.userId, isFriend: false,
          preview: 'guest', visibility: 'public',
          privacy: derivedProfilePrivacy('public'),
          presence: hide ? null : presenceOf(targetUser),
          online: hide ? null : !!targetUser.ws, roomCode: null,
          gallery: [], social: {}, stats: null, history: [], favorites: [],
          likedVideos: [],
        },
      };
    } else {
      return { error: ['target-not-found', 'Pessoa não encontrada.'] };
    }
  }
  if (!accountsEnabled()) {
    return { error: ['no-database', 'Contas ainda não foram ligadas neste servidor.'] };
  }
  if (!row) {
    row = (await dbQuery('SELECT * FROM watch_accounts WHERE id=$1', [accountId])).rows[0] || null;
  }
  if (!row) return { error: ['target-not-found', 'Pessoa não encontrada.'] };
  targetUser = users.get(accountId) || targetUser;
  const isSelf = viewer.accountId === accountId || viewer.userId === accountId;
  const isFriend = isSelf ? false : await areFriends(viewer, accountId);
  const settings = await loadWatchSettings(accountId);
  const visibility = (targetUser && PROFILE_VISIBILITIES.includes(targetUser.profileVisibility))
    ? targetUser.profileVisibility : settings.profileVisibility;
  const hidePresence = targetUser && targetUser.prefs
    ? !!targetUser.prefs.hidePresence : settings.hidePresence;
  // Privacidade por seção: explícita guardada manda; sem ela deriva da
  // visibilidade geral. Prévia: self completa; amigo vê o que é
  // publico/amigos; não-amigo só o publico. Sem nenhuma seção visível
  // (e sem ser dono/amigo com acesso), a prévia é limited: só o básico,
  // sem bio e com presença oculta — como era com friends/private.
  const explicitPrivacy = (targetUser && targetUser.profilePrivacy) || settings.privacy;
  const privacy = { ...derivedProfilePrivacy(visibility), ...(explicitPrivacy || {}) };
  const canSee = section => isSelf || privacy[section] === 'publico' ||
    (privacy[section] === 'amigos' && isFriend);
  const anySectionVisible = PROFILE_PRIVACY_SECTIONS.some(canSee);
  let preview = 'public';
  if (isSelf) preview = 'self';
  else if (isFriend && anySectionVisible) preview = 'friend';
  else if (!anySectionVisible) preview = 'limited';
  const limited = preview === 'limited';
  const presenceHidden = limited || (hidePresence && !isSelf && !isFriend);
  const online = !!(targetUser && targetUser.ws);
  const profile = {
    userId: accountId, account: true,
    name: targetUser ? targetUser.name : row.name,
    handle: row.handle,
    avatar: targetUser && targetUser.avatar ? targetUser.avatar
      : JSON.stringify({ e: row.emoji || '🍿', c: row.color || '#ff2e78' }),
    verified: !!row.verified || verifiedUsers.has(accountId) ||
      (targetUser ? isVerifiedUser(targetUser) : false),
    isCreator: !!row.is_creator || (targetUser ? isCreatorUser(targetUser) : false) ||
      !!(creator && creator.userId === accountId),
    bio: limited ? '' : (row.bio || (targetUser ? targetUser.bio || '' : '')),
    photo: limited ? null : photoFromAvatar(
      targetUser && targetUser.avatar ? targetUser.avatar : null),
    joinedAt: Number(row.created_at), createdAt: Number(row.created_at),
    isSelf, isFriend, preview, visibility, privacy,
    presence: presenceHidden ? null : (online ? presenceOf(targetUser) : 'offline'),
    online: presenceHidden ? null : online,
    roomCode: (isSelf || isFriend) && online ? (targetUser.roomCode || null) : null,
    gallery: [], social: {}, stats: null, history: [], favorites: [], likedVideos: [],
  };
  if (isSelf || isFriend) profile.friendCode = row.friend_code;
  if (isSelf) {
    profile.settings = {
      hidePresence, restrictInvites: settings.restrictInvites,
      profileVisibility: visibility, privacy,
    };
  }
  if (limited) return { profile };
  const [galleryRows, socialRows, stats] = await Promise.all([
    dbQuery(`SELECT id, data_url, created_at FROM watch_gallery
             WHERE account_id=$1 ORDER BY created_at ASC, sort_order ASC LIMIT $2`,
      [accountId, WATCH_GALLERY_MAX]).then(r => r.rows),
    dbQuery('SELECT network, url FROM watch_social_links WHERE account_id=$1',
      [accountId]).then(r => r.rows),
    computeWatchStats(accountId, viewer, msg.tzOffsetMinutes),
  ]);
  if (canSee('gallery')) profile.gallery = galleryView(galleryRows);
  if (canSee('social')) for (const r of socialRows) profile.social[r.network] = r.url;
  if (canSee('stats')) profile.stats = stats;
  if (canSee('videos')) {
    const [historyRows, favoriteRows, likedRows] = await Promise.all([
      dbQuery(`SELECT * FROM watch_history_events WHERE account_id=$1
               ORDER BY ts DESC LIMIT 50`, [accountId]).then(r => r.rows),
      dbQuery(`SELECT * FROM watch_favorites WHERE account_id=$1
               ORDER BY created_at DESC LIMIT $2`,
        [accountId, WATCH_FAVORITES_MAX]).then(r => r.rows),
      dbQuery(`SELECT * FROM watch_video_likes WHERE account_id=$1
               ORDER BY created_at DESC LIMIT 50`, [accountId]).then(r => r.rows),
    ]);
    profile.history = historyRows.map(historyEventView);
    profile.favorites = favoriteRows.map(favoriteView);
    profile.likedVideos = likedRows.map(r => ({
      videoKey: r.video_key, ytId: r.yt_id || null, url: r.url || null,
      title: r.title || null, siteId: r.site_id || null,
      siteName: r.site_id || null, type: r.yt_id ? 'yt' : 'page',
      thumb: r.yt_id ? 'https://i.ytimg.com/vi/' + r.yt_id + '/hqdefault.jpg' : null,
      createdAt: Number(r.created_at), ts: Number(r.created_at),
    }));
  }
  return { profile };
}
async function handleWatchProfile(user, msg) {
  const action = clean(msg.action, 24);
  const fail = (code, message) => send(user.ws, { t: 'watch-profile', action, ok: false, code, message });
  const ok = extra => send(user.ws, { t: 'watch-profile', action, ok: true, ...(extra || {}) });
  if (!['get', 'stats', 'update', 'gallery-add', 'gallery-remove',
        'record-history', 'favorite', 'unfavorite'].includes(action)) {
    return fail('unknown-action', 'Ação de perfil desconhecida.');
  }
  try {
    if (action === 'get' || action === 'stats') {
      const built = await buildWatchProfile(user, msg);
      if (built.error) return fail(built.error[0], built.error[1]);
      if (action === 'stats') {
        if (!built.profile.stats) {
          return fail('profile-private', 'As estatísticas dessa pessoa são privadas.');
        }
        return ok({ targetUserId: built.profile.userId, stats: built.profile.stats });
      }
      return ok({ profile: built.profile });
    }
    // Daqui pra baixo é escrita na própria conta.
    if (!accountsEnabled()) {
      return fail('no-database', 'Contas ainda não foram ligadas neste servidor. Nada foi salvo.');
    }
    if (!user.accountId) {
      return fail('account-required', 'Entre na sua conta pra salvar isso no seu perfil.');
    }
    if (watchResetInProgress) {
      return fail('reset-in-progress', 'O Watch Party está sendo apagado agora. Tenta em instantes.');
    }
    const accountId = user.accountId;
    if (action === 'update') {
      // Alias do app antigo: {profile:{bio,social,privacy}} vira o shape
      // documentado. gallery/photo dentro de profile são ignorados de
      // propósito (galeria só por gallery-add/remove; foto é o avatar).
      const legacy = (msg.profile && typeof msg.profile === 'object') ? msg.profile : null;
      const bioIn = msg.bio !== undefined ? msg.bio : (legacy ? legacy.bio : undefined);
      const privacyIn = msg.privacy != null ? msg.privacy
        : (legacy && legacy.privacy != null ? legacy.privacy : null);
      // Valida tudo antes de aplicar qualquer parte.
      let social = null;
      if (msg.social != null) {
        const validated = validateSocialLinks(msg.social);
        if (!validated.ok) return fail(validated.code, validated.message);
        social = validated.links;
      } else if (legacy && legacy.social != null) {
        const normalized = normalizeLegacySocial(legacy.social);
        if (normalized && Object.keys(normalized).length) {
          const validated = validateSocialLinks(normalized);
          if (!validated.ok) return fail(validated.code, validated.message);
          social = validated.links;
        }
      }
      if (msg.profileVisibility != null &&
          !PROFILE_VISIBILITIES.includes(msg.profileVisibility)) {
        return fail('invalid-visibility', 'Visibilidade inválida (public, friends ou private).');
      }
      let privacy = null;
      if (privacyIn != null) {
        const validated = normalizeProfilePrivacy(privacyIn);
        if (!validated.ok) return fail(validated.code, validated.message);
        privacy = validated.privacy;
      }
      if (typeof bioIn === 'string' || bioIn === null) {
        user.bio = bioIn === null ? '' : clean(bioIn, 160);
        await trackWatchWrite(dbQuery('UPDATE watch_accounts SET bio=$1 WHERE id=$2',
          [user.bio, accountId]));
      }
      if (social) {
        for (const [network, url] of Object.entries(social)) {
          if (url === null) {
            await trackWatchWrite(dbQuery(
              'DELETE FROM watch_social_links WHERE account_id=$1 AND network=$2',
              [accountId, network]));
          } else {
            await trackWatchWrite(dbQuery(
              `INSERT INTO watch_social_links(account_id,network,url,updated_at)
               VALUES($1,$2,$3,$4)
               ON CONFLICT(account_id,network) DO UPDATE SET url=EXCLUDED.url,
                 updated_at=EXCLUDED.updated_at`,
              [accountId, network, url, now()]));
          }
        }
      }
      let settingsChanged = false;
      if (privacy) {
        // Seção informada manda; o resto mantém o que já valia.
        const base = user.profilePrivacy ||
          derivedProfilePrivacy(user.profileVisibility || 'public');
        user.profilePrivacy = { ...base, ...privacy };
        if (msg.profileVisibility == null && privacy.stats) {
          user.profileVisibility = privacy.stats === 'publico' ? 'public'
            : privacy.stats === 'amigos' ? 'friends' : 'private';
        }
        settingsChanged = true;
      }
      if (msg.profileVisibility != null) {
        user.profileVisibility = msg.profileVisibility;
        // Visibilidade geral sozinha volta a derivar as seções dela.
        if (!privacy) user.profilePrivacy = null;
        settingsChanged = true;
      }
      if (typeof msg.hidePresence === 'boolean' || typeof msg.restrictInvites === 'boolean') {
        user.prefs = {
          hidePresence: typeof msg.hidePresence === 'boolean'
            ? msg.hidePresence : !!(user.prefs && user.prefs.hidePresence),
          restrictInvites: typeof msg.restrictInvites === 'boolean'
            ? msg.restrictInvites : !!(user.prefs && user.prefs.restrictInvites),
        };
        settingsChanged = true;
      }
      if (settingsChanged) {
        await persistWatchSettings(user);
        broadcastPublicRooms();
      }
      const built = await buildWatchProfile(user, { tzOffsetMinutes: msg.tzOffsetMinutes });
      if (built.error) return fail(built.error[0], built.error[1]);
      notifyFriendsPresence(user);
      return ok({ profile: built.profile });
    }
    if (action === 'gallery-add') {
      const photo = validateGalleryPhoto(msg.dataUrl || msg.src || msg.photo || msg.data);
      if (!photo.ok) return fail(photo.code, photo.message);
      const countRow = (await dbQuery(
        'SELECT COUNT(*) AS c FROM watch_gallery WHERE account_id=$1', [accountId])).rows[0];
      const count = parseInt(countRow.c, 10) || 0;
      if (count >= WATCH_GALLERY_MAX) {
        return fail('gallery-full', 'Galeria cheia (' + WATCH_GALLERY_MAX + ' fotos). Apaga uma pra colocar outra.');
      }
      const id = 'ph_' + crypto.randomBytes(9).toString('hex');
      await trackWatchWrite(dbQuery(
        'INSERT INTO watch_gallery(id,account_id,data_url,created_at,sort_order) VALUES($1,$2,$3,$4,$5)',
        [id, accountId, photo.dataUrl, now(), count]));
      const rows = (await dbQuery(
        `SELECT id, data_url, created_at FROM watch_gallery WHERE account_id=$1
         ORDER BY created_at ASC, sort_order ASC`, [accountId])).rows;
      return ok({ photoId: id, gallery: galleryView(rows) });
    }
    if (action === 'gallery-remove') {
      const photoId = clean(msg.photoId || msg.id, 64);
      const deleted = await trackWatchWrite(dbQuery(
        'DELETE FROM watch_gallery WHERE id=$1 AND account_id=$2', [photoId, accountId]));
      if (!deleted.rowCount) return fail('photo-not-found', 'Foto não encontrada na sua galeria.');
      const rows = (await dbQuery(
        `SELECT id, data_url, created_at FROM watch_gallery WHERE account_id=$1
         ORDER BY created_at ASC, sort_order ASC`, [accountId])).rows;
      return ok({ gallery: galleryView(rows) });
    }
    if (action === 'record-history') {
      // Documentado: {history:{...}}. Alias do app antigo: {item:{...}}
      // ou lote {items:[...]} (sincronização inicial, máx. 50; item
      // inválido é pulado e contado, dedupe por clientEventId não
      // consome o limite de ritmo).
      const batch = Array.isArray(msg.items) ? msg.items.slice(0, 50) : null;
      const singles = batch || [
        (msg.history && typeof msg.history === 'object') ? msg.history
        : (msg.item && typeof msg.item === 'object') ? msg.item : msg,
      ];
      const recordOne = async raw => {
        const validated = validateWatchItem(raw);
        if (!validated.ok) return { error: validated };
        const clientEventId = clean(raw && raw.clientEventId, 64) || null;
        if (clientEventId) {
          const existing = (await dbQuery(
            'SELECT * FROM watch_history_events WHERE account_id=$1 AND client_event_id=$2',
            [accountId, clientEventId])).rows[0];
          if (existing) return { event: historyEventView(existing), deduped: true };
        }
        const t = now();
        if (!Array.isArray(user.historyTimes)) user.historyTimes = [];
        user.historyTimes = user.historyTimes.filter(x => t - x < WATCH_HISTORY_RATE_WINDOW_MS);
        if (user.historyTimes.length >= WATCH_HISTORY_RATE_LIMIT) {
          return { error: { code: 'rate-limited', message: 'Histórico rápido demais. Espera um pouco.' } };
        }
        user.historyTimes.push(t);
        const item = validated.item;
        const id = 'hist_' + crypto.randomBytes(9).toString('hex');
        await trackWatchWrite(dbQuery(
          `INSERT INTO watch_history_events
             (id,account_id,client_event_id,site_id,site_name,title,url,yt_id,
              duration_sec,views,watched_sec,ts)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
          [id, accountId, clientEventId, item.siteId, item.siteName, item.title,
           item.url, item.ytId, item.durationSec, item.views, item.watchedSec, t]));
        return {
          event: {
            id, siteId: item.siteId, siteName: item.siteName, title: item.title,
            url: item.url, ytId: item.ytId, thumb: item.thumb,
            durationSec: item.durationSec, views: item.views,
            watchedSec: item.watchedSec, ts: t, type: item.ytId ? 'yt' : 'page',
          },
        };
      };
      if (!batch) {
        const result = await recordOne(singles[0]);
        if (result.error) return fail(result.error.code, result.error.message);
        return ok({ event: result.event, ...(result.deduped ? { deduped: true } : {}) });
      }
      const events = [], skipped = [];
      let deduped = 0;
      for (const raw of batch) {
        const result = await recordOne(raw);
        if (result.error) skipped.push({ code: result.error.code, message: result.error.message });
        else { events.push(result.event); if (result.deduped) deduped++; }
      }
      if (!events.length && skipped.length) return fail(skipped[0].code, skipped[0].message);
      return ok({ events, recorded: events.length - deduped, deduped, skipped });
    }
    if (action === 'favorite' || action === 'unfavorite') {
      let key = clean(msg.key, 600) || null;
      let item = null, kind = null;
      if (!key || action === 'favorite') {
        const raw = (msg.favorite && typeof msg.favorite === 'object') ? msg.favorite
          : (msg.item && typeof msg.item === 'object') ? msg.item
          : (msg.video && typeof msg.video === 'object') ? msg.video : msg;
        const validated = validateWatchItem(raw);
        if (!validated.ok) return fail(validated.code, validated.message);
        item = validated.item;
        kind = raw.kind === 'site' || raw.kind === 'video'
          ? raw.kind : (item.ytId ? 'video' : 'site');
        key = kind + ':' + item.siteId + ':' + (item.ytId || item.url || item.siteId);
      }
      if (action === 'favorite') {
        const existing = (await dbQuery(
          'SELECT fav_key FROM watch_favorites WHERE account_id=$1 AND fav_key=$2',
          [accountId, key])).rows[0];
        if (!existing) {
          const countRow = (await dbQuery(
            'SELECT COUNT(*) AS c FROM watch_favorites WHERE account_id=$1',
            [accountId])).rows[0];
          if ((parseInt(countRow.c, 10) || 0) >= WATCH_FAVORITES_MAX) {
            return fail('favorites-full', 'Favoritos cheios (' + WATCH_FAVORITES_MAX + ').');
          }
        }
        await trackWatchWrite(dbQuery(
          `INSERT INTO watch_favorites
             (account_id,fav_key,kind,site_id,site_name,title,url,yt_id,created_at)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
           ON CONFLICT(account_id,fav_key) DO UPDATE SET title=EXCLUDED.title,
             site_name=EXCLUDED.site_name, url=EXCLUDED.url`,
          [accountId, key, kind, item.siteId, item.siteName, item.title,
           item.url, item.ytId, now()]));
      } else {
        await trackWatchWrite(dbQuery(
          'DELETE FROM watch_favorites WHERE account_id=$1 AND fav_key=$2',
          [accountId, key]));
      }
      const rows = (await dbQuery(
        `SELECT * FROM watch_favorites WHERE account_id=$1
         ORDER BY created_at DESC LIMIT $2`, [accountId, WATCH_FAVORITES_MAX])).rows;
      return ok({ key, favorites: rows.map(favoriteView) });
    }
  } catch (e) {
    console.error('handleWatchProfile', action, e.message);
    return fail('server-error', 'Erro no perfil. Tenta de novo em instantes.');
  }
}

// ---------- like do vídeo atual da sala (v1.7.0) ----------
// Protocolo: {t:'watch-video', action:'like'|'unlike'|'status'} na sala.
// Resposta/broadcast: {t:'video-like', ok, action, roomCode, videoKey,
// ytId, title, likes, youLiked} — contagem real persistente por conta.
// Convidado vê a contagem (status) mas curtir exige conta, sem fingir.
function currentVideoItem(room) {
  const internal = room.watchInternal;
  if (!internal) return null;
  const validated = validateWatchItem({
    siteId: internal.siteId || undefined, url: internal.url || undefined,
    ytId: internal.ytId || undefined, title: internal.title,
    siteName: internal.siteName || undefined,
  });
  if (!validated.ok) return null;
  const item = validated.item;
  return { ...item, key: item.ytId ? 'yt:' + item.ytId : 'url:' + (item.url || item.siteId) };
}
async function refreshVideoLikes(room) {
  const item = currentVideoItem(room);
  if (!item || !accountsEnabled()) {
    room.videoLikes = item ? { key: item.key, count: 0, likers: new Set() } : null;
    return room.videoLikes;
  }
  try {
    const rows = (await dbQuery(
      'SELECT account_id FROM watch_video_likes WHERE video_key=$1 LIMIT 1000',
      [item.key])).rows;
    const countRow = (await dbQuery(
      'SELECT COUNT(*) AS c FROM watch_video_likes WHERE video_key=$1',
      [item.key])).rows[0];
    // Vídeo trocou enquanto consultava: não sobrescreve o cache novo.
    const current = currentVideoItem(room);
    if (!current || current.key !== item.key) return room.videoLikes;
    room.videoLikes = {
      key: item.key, count: parseInt(countRow.c, 10) || 0,
      likers: new Set(rows.map(r => r.account_id)),
    };
    if (room.watch) room.watch.likes = room.videoLikes.count;
  } catch (e) { console.error('refreshVideoLikes', e.message); }
  return room.videoLikes;
}
function broadcastVideoLike(room, item, byUserId) {
  for (const m of room.members.values()) {
    const u = users.get(m.userId);
    sendToUser(m.userId, {
      t: 'video-like', ok: true, roomCode: room.code, videoKey: item.key,
      ytId: item.ytId, title: item.title,
      likes: room.videoLikes ? room.videoLikes.count : 0,
      youLiked: !!(room.videoLikes && u && u.accountId &&
        room.videoLikes.likers.has(u.accountId)),
      by: byUserId || null,
    });
  }
}
async function handleWatchVideo(user, msg) {
  const action = clean(msg.action, 16);
  const fail = (code, message) =>
    send(user.ws, { t: 'watch-video', action, ok: false, code, message });
  if (!['like', 'unlike', 'status'].includes(action)) {
    return fail('unknown-action', 'Ação de vídeo desconhecida.');
  }
  const room = rooms.get(user.roomCode || '');
  if (!room) return fail('not-in-room', 'Você não está numa sala.');
  const item = currentVideoItem(room);
  if (!item) return fail('no-current-video', 'Não tem vídeo tocando agora pra curtir.');
  try {
    if (action === 'status') {
      await refreshVideoLikes(room);
      return send(user.ws, {
        t: 'watch-video', action, ok: true, roomCode: room.code,
        videoKey: item.key, ytId: item.ytId, title: item.title,
        likes: room.videoLikes ? room.videoLikes.count : 0,
        youLiked: !!(room.videoLikes && user.accountId &&
          room.videoLikes.likers.has(user.accountId)),
      });
    }
    if (!accountsEnabled()) {
      return fail('no-database', 'Contas ainda não foram ligadas neste servidor. Nada foi salvo.');
    }
    if (!user.accountId) {
      return fail('account-required', 'Entre na sua conta pra curtir o vídeo.');
    }
    if (watchResetInProgress) {
      return fail('reset-in-progress', 'O Watch Party está sendo apagado agora. Tenta em instantes.');
    }
    if (action === 'like') {
      await trackWatchWrite(dbQuery(
        `INSERT INTO watch_video_likes(account_id,video_key,yt_id,url,title,site_id,created_at)
         VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
        [user.accountId, item.key, item.ytId, item.url, item.title, item.siteId, now()]));
    } else {
      await trackWatchWrite(dbQuery(
        'DELETE FROM watch_video_likes WHERE account_id=$1 AND video_key=$2',
        [user.accountId, item.key]));
    }
    await refreshVideoLikes(room);
    broadcastVideoLike(room, item, user.userId);
    return send(user.ws, {
      t: 'watch-video', action, ok: true, roomCode: room.code,
      videoKey: item.key, ytId: item.ytId, title: item.title,
      likes: room.videoLikes ? room.videoLikes.count : 0,
      youLiked: action === 'like',
    });
  } catch (e) {
    console.error('handleWatchVideo', action, e.message);
    return fail('server-error', 'Erro ao curtir o vídeo. Tenta de novo em instantes.');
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
    isPublic: roomEntryMode(r) === 'public', entryMode: roomEntryMode(r),
    accessMode: accessModeOf(r),
    nearby: nearbySummary(r), approxPlace: approxPlaceOf(r), limit: r.limit,
    count: visibleCount(r), totalMembers: r.members.size,
    ownerId: r.adminId, ownerName: (users.get(r.adminId) || {}).name || '—',
    watching: watchingView(r, null), createdAt: r.createdAt,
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
      globeRooms: allRooms.filter(r => r.approxPlace && r.count > 0).length,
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
  // v1.7.0: sessões de presença abertas e cache de estatísticas morrem
  // com as tabelas (fechamento/checkpoint depois não ressuscita linha).
  // Convites/salas/amizades em memória são compartilhados com FF Voice,
  // THS Party e LUDO e ficam, como no reset original.
  presenceSessions.clear();
  largestRoomCache.clear();
  roomsJoinedCache.clear();
  for (const room of rooms.values()) {
    room.videoLikes = null;
    if (room.watch) room.watch.likes = 0;
    // Planeta: configuração de lugar apaga junto no reset (a sala fica,
    // mas some do globo até o dono ligar de novo).
    if (room.globe) { room.globe = null; }
  }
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
    u.profileVisibility = 'public';
    u.profilePrivacy = null;
    u.historyTimes = [];
    affectedUsers.push(u);
    const room = u.roomCode ? rooms.get(u.roomCode) : null;
    if (room) affectedRooms.add(room);
  }
  // Quem está na sala vê selo/@/CRIADOR sumirem; a sala continua de pé.
  for (const room of affectedRooms) broadcastRoom(room);
  for (const u of affectedUsers) if (u.ws) notifyFriendsPresence(u);
  // Globo zerou mesmo se ninguém tinha identidade Watch: avisa todo mundo.
  broadcastPublicRooms();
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
    // reivindicado por outra conexão. Escopo fechado: só as tabelas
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
      // v1.7.0: idem pras escritas de perfil/estatísticas/histórico.
      await awaitWatchWrites();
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
      notifyInviteesOfRoom(code);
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
        trackWatchWrite(dbQuery('UPDATE watch_accounts SET name=$1, emoji=$2, color=$3, bio=$4 WHERE id=$5',
          [user.name, emoji, color, user.bio || '', user.accountId])
          .catch(e => console.error('update-profile db', e.message)));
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
      // Modo de entrada (v1.7.0): explícito manda; sem ele, o isPublic
      // antigo continua valendo (privada antiga entra pelo código/link).
      // Documentado: entryMode. Alias do app antigo: accessMode/mode
      // com invite|friends|public|nearby (location ou approxLocation).
      const explicitMode = entryModeFromMsg(msg);
      if ((msg.entryMode != null || msg.accessMode != null || msg.mode != null) &&
          !explicitMode) {
        return err(ws, 'invalid-entry-mode', 'Modo de entrada inválido.');
      }
      let code = makeCode(6);
      while (rooms.has(code)) code = makeCode(6);
      const room = {
        code, name, limit,
        description: clean(msg.description, 120),
        icon: ROOM_ICONS.includes(msg.icon) ? msg.icon : 'cinema',
        isPublic: !!msg.isPublic,
        entryMode: explicitMode || (msg.isPublic ? 'public' : 'invite-only'),
        legacyCodeJoin: !explicitMode && !msg.isPublic,
        nearby: null, globe: null, watchInternal: null, videoLikes: null,
        inviteCode: makeCode(10),
        adminId: user.userId,
        members: new Map(), banned: new Set(), coAdmins: new Set(), chat: [],
        createdAt: now(), emptySince: null, emptyTimer: null,
        ludo: null, ludoSeq: 0, watch: null,
      };
      if (explicitMode) {
        const entryError = applyEntryMode(room, explicitMode, msg);
        if (entryError) return err(ws, entryError[0], entryError[1]);
      }
      const globeSetting = globeSettingFromMsg(msg);
      if (Array.isArray(globeSetting)) return err(ws, globeSetting[0], globeSetting[1]);
      if (globeSetting.present !== false) room.globe = globeSetting.globe;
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
      const entryError = checkRoomEntry(user, room, msg);
      if (entryError) return err(ws, entryError[0], entryError[1]);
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
      // location aproximada opcional só pra listar salas nearby perto;
      // é arredondada, comparada e descartada (nunca guardada).
      send(ws, {
        t: 'public-rooms',
        // Ecoa requestId pra cliente distinguir resposta de broadcast.
        requestId: clean(msg.requestId, 64) || null,
        rooms: publicRoomsList(user.userId, msg.location || msg.approxLocation),
      });
      return;

    case 'list-globe-rooms':
      // Planeta: só salas reais com gente, permissão do dono e modo que
      // pode listar pra este usuário (ver canListGlobeRoom).
      send(ws, globeRoomsPayload(user.userId, clean(msg.requestId, 64) || null));
      return;

    case 'set-prefs': {
      // Preferências impostas no servidor (v1.4.0): restringir convites
      // (só amigos convidam) e ocultar presença pra não-amigos.
      // v1.7.0: pra conta, persiste no banco (vale offline e no perfil)
      // e aceita profileVisibility (public|friends|private).
      user.prefs = {
        restrictInvites: !!(msg.prefs && msg.prefs.restrictInvites),
        hidePresence: !!(msg.prefs && msg.prefs.hidePresence),
      };
      const visibility = msg.prefs && msg.prefs.profileVisibility;
      if (PROFILE_VISIBILITIES.includes(visibility)) {
        user.profileVisibility = visibility;
        if (!(msg.prefs && msg.prefs.privacy != null)) user.profilePrivacy = null;
      }
      const privacyIn = msg.prefs && msg.prefs.privacy != null ? msg.prefs.privacy : msg.privacy;
      if (privacyIn != null) {
        const validated = normalizeProfilePrivacy(privacyIn);
        if (!validated.ok) return err(ws, validated.code, validated.message);
        const base = user.profilePrivacy ||
          derivedProfilePrivacy(user.profileVisibility || 'public');
        user.profilePrivacy = { ...base, ...validated.privacy };
      }
      persistWatchSettings(user);
      send(ws, {
        t: 'prefs',
        prefs: { ...user.prefs, profileVisibility: user.profileVisibility || 'public',
          privacy: user.profilePrivacy || derivedProfilePrivacy(user.profileVisibility || 'public') },
      });
      broadcastPublicRooms();
      return;
    }

    case 'room-chat': {
      const room = rooms.get(user.roomCode || '');
      if (!room) return err(ws, 'not-in-room', 'Você não está numa sala.');
      const text = clean(msg.text, 500);
      // Mídia (v1.7.0): imagem data URL limitada/validada OU GIF só por
      // URL https de fonte conhecida (Tenor/Giphy) que o cliente mandar.
      let image = null, gifUrl = null;
      if (msg.image != null && msg.gifUrl != null) {
        return err(ws, 'invalid-chat-media', 'Manda imagem ou GIF, um de cada vez.');
      }
      if (msg.image != null) {
        const photo = validateGalleryPhoto(msg.image, CHAT_IMAGE_MAX_CHARS, CHAT_IMAGE_MAX_BYTES, true);
        if (!photo.ok) return err(ws, 'invalid-chat-image', photo.message);
        image = photo.dataUrl;
      }
      if (msg.gifUrl != null) {
        const url = parseHttpsUrl(msg.gifUrl);
        if (!url || !GIF_HOSTS.some(h => hostMatches(url.hostname.toLowerCase(), h))) {
          return err(ws, 'invalid-gif',
            'GIF só por link https do Tenor ou do Giphy.');
        }
        gifUrl = url.toString();
      }
      if (image || gifUrl) {
        const t = now();
        if (!Array.isArray(user.chatMediaTimes)) user.chatMediaTimes = [];
        user.chatMediaTimes = user.chatMediaTimes.filter(x => t - x < CHAT_MEDIA_RATE_WINDOW_MS);
        if (user.chatMediaTimes.length >= CHAT_MEDIA_RATE_LIMIT) {
          return err(ws, 'rate-limited', 'Mídia rápida demais no chat. Espera um pouco.');
        }
        user.chatMediaTimes.push(t);
      }
      if (!text && !image && !gifUrl) return;
      // Menções @ validadas: só participante visível da sala entra na
      // lista (por userId em msg.mentions ou @handle no texto); menção a
      // quem não está na sala é descartada, nunca inventada.
      const mentionIds = new Set();
      const addMention = candidateId => {
        if (!candidateId || candidateId === user.userId || mentionIds.size >= 8) return;
        const member = room.members.get(candidateId);
        if (member && !member.invisible) mentionIds.add(candidateId);
      };
      if (Array.isArray(msg.mentions)) {
        for (const rawId of msg.mentions.slice(0, 16)) addMention(clean(rawId, 64));
      } else if (text) {
        const tokens = [...text.matchAll(/@([A-Za-z0-9_]{3,20})/g)]
          .map(m => m[1].toLowerCase());
        if (tokens.length) {
          for (const m of room.members.values()) {
            const u = users.get(m.userId);
            if (u && u.handle && tokens.includes(u.handle.toLowerCase())) {
              addMention(m.userId);
            }
          }
        }
      }
      const mentions = [...mentionIds].map(id => {
        const u = users.get(id);
        const member = room.members.get(id);
        return {
          userId: id, name: u ? u.name : member.name,
          handle: u ? (u.handle || null) : null,
        };
      });
      const entry = {
        id: makeCode(8), userId: user.userId, name: user.name,
        avatar: user.avatar || null, handle: user.handle || null,
        verified: isVerifiedUser(user),
        text, ts: now(), kind: image ? 'image' : gifUrl ? 'gif' : 'text',
        mentions,
        ...(image ? { image } : {}),
        ...(gifUrl ? { gifUrl } : {}),
      };
      // Histórico da sala guarda a marca, não os bytes da imagem (o
      // room-state não reenvia foto antiga pra todo mundo toda hora).
      const stored = { ...entry };
      if (image) { delete stored.image; stored.hasImage = true; }
      room.chat.push(stored);
      if (room.chat.length > MAX_CHAT_HISTORY) room.chat.splice(0, room.chat.length - MAX_CHAT_HISTORY);
      for (const m of room.members.values()) sendToUser(m.userId, { t: 'room-chat', message: entry });
      for (const mention of mentions) {
        sendToUser(mention.userId, { t: 'mention', roomCode: room.code, message: entry });
      }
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

    case 'watch-profile':
      handleWatchProfile(user, msg);
      return;

    case 'watch-video':
      handleWatchVideo(user, msg);
      return;

    case 'video-like':
      // Alias do app antigo: {t:'video-like', liked} curte/descurte o
      // vídeo atual da sala, igual a watch-video like/unlike.
      handleWatchVideo(user, { action: msg.liked ? 'like' : 'unlike' });
      return;

    case 'pending-invites':
      send(ws, { t: 'pending-invites', invites: pendingInvitesFor(user.userId) });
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
        const prevKey = room.videoLikes ? room.videoLikes.key : null;
        room.watch = next;
        // Interno pro like do vídeo atual: não vai pra lista/cartão.
        room.watchInternal = v ? {
          ytId, url: clean(v.url, 500) || null,
          siteId: clean(v.siteId, 40).toLowerCase() || (ytId ? 'youtube' : null),
          siteName: clean(v.siteName, 40) || null,
          title: next.title,
        } : null;
        const item = currentVideoItem(room);
        if (!item || item.key !== prevKey) {
          room.videoLikes = item ? { key: item.key, count: 0, likers: new Set() } : null;
          if (item) {
            refreshVideoLikes(room).then(() => {
              broadcastRoom(room); broadcastPublicRooms();
            });
          }
        } else if (room.watch && room.videoLikes) {
          room.watch.likes = room.videoLikes.count;
        }
        if (changed) { broadcastPublicRooms(); notifyAdmins(); notifyInviteesOfRoom(room.code); }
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
      // Sala só pra amigos do dono: convite pra quem não é amigo do dono
      // nem sai (imposto aqui, não só no join).
      if (roomEntryMode(room) === 'friends-only' && !user.isCreatorAdmin &&
          !isFriendOf(to, room.adminId)) {
        return err(ws, 'entry-friends-only',
          'Esta sala é só pra amigos do dono; ' + target.name + ' não é amigo do dono.');
      }
      // Restringir convites: só amigos podem convidar (imposto aqui).
      if (target.prefs && target.prefs.restrictInvites && !user.isCreatorAdmin) {
        const set = friendships.get(to);
        if (!set || !set.has(user.userId)) {
          return err(ws, 'invites-restricted', target.name + ' só aceita convites de amigos.');
        }
      }
      // v1.7.0: convite repetido pra mesma sala renova o pendente em vez
      // de duplicar na home; todo convite nasce com expiração.
      let invite = (inviteHistory.get(to) || []).find(i =>
        i.from === user.userId && i.to === to && i.roomCode === room.code &&
        (i.status === 'sent' || i.status === 'offline'));
      if (invite) {
        invite.ts = now();
        invite.expiresAt = invite.ts + INVITE_TTL_MS;
        invite.roomName = room.name;
        invite.fromName = user.name;
        invite.status = target.ws ? 'sent' : 'offline';
      } else {
        invite = {
          id: makeCode(10), from: user.userId, fromName: user.name,
          to, toName: target.name, roomCode: room.code, roomName: room.name,
          ts: now(), expiresAt: now() + INVITE_TTL_MS,
          status: target.ws ? 'sent' : 'offline',
        };
        recordInvite(user.userId, invite);
        recordInvite(to, invite);
      }
      const inviteView = pendingInviteView(invite, to) || invite;
      if (target.ws) {
        sendToUser(to, { t: 'invite', invite: inviteView });
        sendPendingInvites(to);
      }
      send(ws, {
        t: 'invite-sent', invite: inviteView,
        message: target.ws ? 'Convite enviado para ' + target.name + '.'
                           : target.name + ' está offline; o convite aparece na home dele se a sala continuar aberta.',
      });
      return;
    }

    case 'invite-response': {
      const from = clean(msg.from, 64);
      const accepted = !!msg.accepted;
      const roomCode = clean(msg.roomCode, 12).toUpperCase();
      const pending = (inviteHistory.get(user.userId) || []).find(i =>
        i.to === user.userId && i.from === from && i.roomCode === roomCode &&
        (i.status === 'sent' || i.status === 'offline'));
      const expiredInvite = pending && inviteExpiresAt(pending) <= now() ? pending
        : (inviteHistory.get(user.userId) || []).find(i =>
            i.to === user.userId && i.from === from && i.roomCode === roomCode &&
            i.status === 'expired');
      if (expiredInvite && !pending) {
        sendPendingInvites(user.userId);
        return err(ws, 'invite-expired', 'Esse convite expirou. Pede pra te convidarem de novo.');
      }
      if (pending && inviteExpiresAt(pending) <= now()) {
        pending.status = 'expired';
        sendPendingInvites(user.userId);
        return err(ws, 'invite-expired', 'Esse convite expirou. Pede pra te convidarem de novo.');
      }
      for (const uid of [user.userId, from]) {
        const list = inviteHistory.get(uid) || [];
        const inv = list.find(i => i.to === user.userId && i.from === from && i.roomCode === roomCode &&
          (i.status === 'sent' || i.status === 'offline'));
        if (inv) inv.status = accepted ? 'accepted' : 'declined';
      }
      sendToUser(from, {
        t: 'invite-response', from: user.userId, fromName: user.name,
        accepted, roomCode,
      });
      send(ws, {
        t: 'invite-history', invites: inviteHistory.get(user.userId) || [],
        pendingInvites: pendingInvitesFor(user.userId),
      });
      return;
    }

    case 'invite-history':
      send(ws, {
        t: 'invite-history', invites: inviteHistory.get(user.userId) || [],
        pendingInvites: pendingInvitesFor(user.userId),
      });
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
      // Documentado: update-room {name?,description?,icon?,limit?,
      // entryMode?,location?,globe?{enabled,countryCode,city}}.
      // Aliases do app antigo: set-access
      // {mode|accessMode,approxLocation}, rename {name}, set-limit {limit}
      // — todos só do dono, como o update-room.
      if (action === 'update-room' || action === 'set-access' ||
          action === 'rename' || action === 'set-limit') {
        if (msg.limit != null) {
          const wanted = Math.max(2, Math.min(MAX_ROOM_LIMIT, parseInt(msg.limit, 10) || room.limit));
          if (wanted < room.members.size) {
            return err(ws, 'limit-too-small', 'O limite não pode ser menor que os participantes atuais (' + room.members.size + ').');
          }
        }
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
        if (msg.rotateInviteCode === true) room.inviteCode = makeCode(10);
        const globeSetting = globeSettingFromMsg(msg);
        if (Array.isArray(globeSetting)) return err(ws, globeSetting[0], globeSetting[1]);
        if (globeSetting.present !== false) room.globe = globeSetting.globe;
        if (msg.entryMode != null || msg.accessMode != null || msg.mode != null) {
          const entryError = applyEntryMode(room,
            msg.entryMode != null ? msg.entryMode
              : msg.accessMode != null ? msg.accessMode : msg.mode, msg);
          if (entryError) return err(ws, entryError[0], entryError[1]);
        } else if (typeof msg.isPublic === 'boolean' && action === 'update-room') {
          // App antigo alternando pública/privada: privada volta a ser
          // invite-only com entrada pelo código/link, como sempre foi.
          room.entryMode = msg.isPublic ? 'public' : 'invite-only';
          room.isPublic = msg.isPublic;
          room.legacyCodeJoin = !msg.isPublic;
          room.nearby = null;
        } else if (roomEntryMode(room) === 'nearby' &&
                   (msg.location || msg.approxLocation || msg.nearbyRadiusKm != null)) {
          // Dono renova centro/raio da sala nearby sem trocar o modo.
          const entryError = applyEntryMode(room, 'nearby', msg);
          if (entryError) return err(ws, entryError[0], entryError[1]);
        }
        broadcastRoom(room);
        broadcastPublicRooms();
        notifyInviteesOfRoom(room.code);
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
        notifyInviteesOfRoom(room.code);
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
        'creator-google-direct', 'watch-reset', 'home-invites',
        'room-entry-modes', 'nearby-rooms', 'chat-mentions', 'chat-media',
        'globe-rooms',
        ...(accountsEnabled()
          ? ['accounts', 'profile-social', 'watch-profile', 'watch-stats',
             'watch-history', 'watch-gallery', 'video-likes', 'planet-globe', 'keep-connected']
          : [])],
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
        // v1.7.0: privacidade persistida da conta (ocultar presença,
        // restringir convites, visibilidade do perfil) já vale no register.
        const settings = await loadWatchSettings(userId);
        u.prefs = {
          hidePresence: settings.hidePresence,
          restrictInvites: settings.restrictInvites,
        };
        u.profileVisibility = settings.profileVisibility;
        u.profilePrivacy = settings.privacy;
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
      // v1.7.0: tempo conectado conta daqui (só register com session).
      if (accountRow) startPresenceSession(u, ws);
      // Convite que chegou offline agora foi entregue na home.
      for (const inv of inviteHistory.get(userId) || []) {
        if (inv.to === userId && inv.status === 'offline' &&
            inviteExpiresAt(inv) > now()) inv.status = 'sent';
      }
      send(ws, {
        t: 'registered',
        you: publicUser(u),
        friends: friendsList(userId),
        publicRooms: publicRoomsList(userId),
        globeRooms: globeRoomsList(userId),
        globeCountries: globeCountriesSummary(globeRoomsList(userId)),
        invites: inviteHistory.get(userId) || [],
        pendingInvites: pendingInvitesFor(userId),
        prefs: {
          ...(u.prefs || { hidePresence: false, restrictInvites: false }),
          profileVisibility: u.profileVisibility || 'public',
          privacy: u.profilePrivacy ||
            derivedProfilePrivacy(u.profileVisibility || 'public'),
        },
        friendRequests: friendRequests.get(userId) || [],
        server: {
          version: SERVER_VERSION, accounts: accountsEnabled(),
          features: ['room-entry-modes', 'nearby-rooms', 'globe-rooms'],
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
    touchPresence(ws);
    try { handle(user, msg); } catch (e) {
      console.error('handle error', msg.t, e);
      err(ws, 'server-error', 'Erro interno do servidor.');
    }
  });

  ws.on('close', () => {
    clearTimeout(registerTimer);
    finalizePresenceSession(ws);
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
  ws.on('pong', () => { ws.isAlive = true; touchPresence(ws); });
});

initDb().catch(e => console.error('initDb', e.message));
server.listen(PORT, () => {
  console.log('FF VOICE PARTY servidor v' + SERVER_VERSION + ' ouvindo na porta ' + PORT);
});
