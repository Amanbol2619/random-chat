const path = require('path');
const http = require('http');
const crypto = require('crypto');
const express = require('express');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_LEN = 1000;              // нэг мессежийн дээд урт
const MSG_PER_SEC = 5;             // спамаас хамгаалах
const MIN_AGE = 18;
const MAX_AGE = 99;
const AGE_RANGE = 5;               // эхлээд ±5 насны зөрүүтэй хүн хайна
const MAX_IMAGE = 2 * 1024 * 1024; // зураг 2MB хүртэл (клиент шахаж явуулна)
const IMAGE_GAP_MS = 2000;         // 2 секундэд нэг зураг
const GRACE_MS = 4 * 60 * 1000;    // өөр апп руу ороод буцаж ирэхийг 4 минут хүлээнэ
const MAX_PENDING = 100;           // хүлээх хугацаанд хадгалах мессежийн тоо

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: MAX_IMAGE + 100 * 1024 });

// зөвхөн JPEG/PNG/WEBP файлыг эхний байтаар нь шалгана
function imageType(buf) {
  if (buf.length < 12) return null;
  if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return 'image/jpeg';
  if (buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) return 'image/png';
  if (buf.toString('ascii', 0, 4) === 'RIFF' && buf.toString('ascii', 8, 12) === 'WEBP') return 'image/webp';
  return null;
}

const MAX_VOICE = 2 * 1024 * 1024; // дуут мессеж 2MB хүртэл (2 минут ~0.5MB)
const MAX_VOICE_SEC = 120;
// WebM (Chrome, Android), MP4 (iPhone Safari), Ogg (Firefox)
function audioType(buf) {
  if (buf.length < 12) return null;
  if (buf[0] === 0x1a && buf[1] === 0x45 && buf[2] === 0xdf && buf[3] === 0xa3) return 'audio/webm';
  if (buf.toString('ascii', 4, 8) === 'ftyp') return 'audio/mp4';
  if (buf.toString('ascii', 0, 4) === 'OggS') return 'audio/ogg';
  return null;
}

/*
 * Нэг хэрэглэгч = нэг session. Socket тасарч дахин холбогдоход (утсан дээр өөр апп руу орох г.м.)
 * session нь 4 минут хадгалагдаж, хамтрагч нь хүлээнэ.
 * sid -> { sid, socket, profile, partner, lastPartner, pending: [], timer }
 */
const sessions = new Map();
let waiting = []; // хайж байгаа хүмүүсийн sid

const OPPOSITE = { male: 'female', female: 'male' };
// true = зөвхөн эсрэг хүйстэй таарна. Одоохондоо унтраасан: хүйс харгалзахгүй хэн ч хэнтэй ч таарна.
const MATCH_OPPOSITE = false;

function isOnline(s) {
  return !!(s && s.socket && s.socket.connected);
}

function broadcastOnline() {
  io.emit('online', sessions.size);
}

function removeFromQueue(sid) {
  waiting = waiting.filter((w) => w !== sid);
}

// хамтрагч руу илгээнэ; түр гарсан бол мессеж, зургийг дараа нь хүргэхээр хадгална
function deliver(s, event, data) {
  if (!s) return;
  if (isOnline(s)) return s.socket.emit(event, data);
  if ((event === 'message' || event === 'image' || event === 'voice') && s.pending.length < MAX_PENDING) {
    s.pending.push([event, data]);
  }
}

function unpair(s, notify = true) {
  const p = s.partner && sessions.get(s.partner);
  s.partner = null;
  s.pending = [];
  if (!p) return;
  p.partner = null;
  p.pending = [];
  // хамтрагч түр гарсан бол буцаж ирэхэд нь «resume» дээр мэдэгдэнэ
  if (notify && isOnline(p)) p.socket.emit('partner-left');
}

function destroy(s) {
  clearTimeout(s.timer);
  removeFromQueue(s.sid);
  unpair(s);
  sessions.delete(s.sid);
  broadcastOnline();
}

function pickRandom(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function findPartner(s) {
  const me = s.profile;
  if (!me) return s.socket.emit('need-profile');

  unpair(s);
  removeFromQueue(s.sid);

  // хаагдсан, түр гарсан, хосолсон хүмүүсийг дарааллаас хасна
  waiting = waiting.filter((id) => {
    const w = sessions.get(id);
    return w && isOnline(w) && !w.partner;
  });

  const want = OPPOSITE[me.gender];
  let candidates = waiting
    .map((id) => sessions.get(id))
    .filter((w) => w.sid !== s.sid && (!MATCH_OPPOSITE || w.profile.gender === want));
  // саяын хүнтэйгээ дахин таарахгүй, өөр хүн байвал
  // мэдээлсэн/блоклосон хүнтэй дахин таарахгүй
  candidates = candidates.filter((w) => !s.blocked.has(w.sid) && !w.blocked.has(s.sid));
  const fresh = candidates.filter((w) => w.sid !== s.lastPartner);
  if (fresh.length) candidates = fresh;
  const close = candidates.filter((w) => Math.abs(w.profile.age - me.age) <= AGE_RANGE);
  const p = close.length ? pickRandom(close) : candidates.length ? pickRandom(candidates) : null;

  if (!p) {
    waiting.push(s.sid);
    s.socket.emit('waiting');
    return;
  }

  removeFromQueue(p.sid);
  s.partner = p.sid;
  p.partner = s.sid;
  s.lastPartner = p.sid;
  p.lastPartner = s.sid;
  s.socket.emit('matched', p.profile);
  p.socket.emit('matched', me);
}

const SID_RE = /^[A-Za-z0-9_-]{16,64}$/;

// ---------- аудио дуудлага: ICE (STUN/TURN) серверүүд ----------
// Metered.ca-ийн эрхийг Render-ын Environment-д хийнэ:
//   METERED_USERNAME + METERED_PASSWORD (шинэ dashboard-ын credential), эсвэл
//   METERED_DOMAIN + METERED_API_KEY (хуучин dashboard).
// Аль нь ч байхгүй бол зөвхөн STUN ашиглана (Wi-Fi дээр ихэнхдээ ажиллана).
const STUN = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }];
let iceCache = { at: 0, servers: null };

function meteredStatic() {
  const username = process.env.METERED_USERNAME;
  const credential = process.env.METERED_PASSWORD;
  if (!username || !credential) return null;
  const host = process.env.METERED_RELAY || 'global.relay.metered.ca';
  return [
    { urls: `stun:stun.relay.metered.ca:80` },
    { urls: `turn:${host}:80`, username, credential },
    { urls: `turn:${host}:80?transport=tcp`, username, credential },
    { urls: `turn:${host}:443`, username, credential },
    { urls: `turns:${host}:443?transport=tcp`, username, credential },
  ];
}

async function getIceServers() {
  const fixed = meteredStatic();
  if (fixed) return [...STUN, ...fixed];
  const domain = process.env.METERED_DOMAIN;
  const key = process.env.METERED_API_KEY;
  if (!domain || !key) return STUN;
  if (iceCache.servers && Date.now() - iceCache.at < 10 * 60 * 1000) return iceCache.servers;
  try {
    const url = `https://${domain}/api/v1/turn/credentials?apiKey=${encodeURIComponent(key)}`;
    const res = await fetch(url, { signal: AbortSignal.timeout(5000) });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const list = await res.json();
    if (!Array.isArray(list) || !list.length) throw new Error('empty');
    iceCache = { at: Date.now(), servers: [...STUN, ...list] };
    return iceCache.servers;
  } catch (e) {
    console.error('TURN credentials failed:', e.message);
    return STUN;
  }
}

// дуудлагын дохиог зөвхөн хамтрагч руу дамжуулна
const CALL_TYPES = new Set([
  'ring', 'accept', 'decline', 'busy', 'offer', 'answer', 'ice', 'end',
  'video-ask', 'video-ok', 'video-no', 'video-on', 'video-off', // видео: хоёулаа зөвшөөрсөн үед л асна
]);
const MAX_SIGNAL = 20 * 1024;

io.on('connection', (socket) => {
  let sid = socket.handshake.auth && socket.handshake.auth.sid;
  let s = SID_RE.test(sid || '') ? sessions.get(sid) : null;

  if (s) {
    // утсан дээр хуучин холболт «амьд» мэт үлдсэн байж болно — шинэ холболт түүнийг орлоно
    if (isOnline(s) && s.socket.id !== socket.id) {
      const old = s.socket;
      s.socket = socket;
      old.emit('replaced');
      old.disconnect(true);
    }
    // буцаж ирлээ
    clearTimeout(s.timer);
    s.socket = socket;
    const p = s.partner && sessions.get(s.partner);
    socket.emit('resume', { profile: s.profile, partner: p ? p.profile : null });
    if (p) {
      for (const [ev, data] of s.pending) socket.emit(ev, data);
      if (isOnline(p)) p.socket.emit('partner-back');
    }
    s.pending = [];
  } else {
    if (!SID_RE.test(sid || '') || sessions.has(sid)) sid = crypto.randomBytes(16).toString('hex');
    s = { sid, socket, profile: null, partner: null, lastPartner: null, pending: [], timer: null, blocked: new Set() };
    sessions.set(sid, s);
    socket.emit('fresh', { sid });
  }
  broadcastOnline();

  let stamps = [];
  let lastImage = 0;
  const partner = () => s.partner && sessions.get(s.partner);

  socket.on('profile', (data, ack) => {
    const age = parseInt(data && data.age, 10);
    const gender = data && data.gender;
    if (!Number.isInteger(age) || age < MIN_AGE || age > MAX_AGE) {
      return ack && ack({ ok: false, error: `Нас ${MIN_AGE}-${MAX_AGE} хооронд байх ёстой` });
    }
    if (!OPPOSITE[gender]) {
      return ack && ack({ ok: false, error: 'Хүйсээ сонгоно уу' });
    }
    s.profile = { age, gender };
    ack && ack({ ok: true });
  });

  socket.on('find', () => findPartner(s));

  // зохисгүй хэрэглэгчийг мэдээлэх: чат дуусна, дахин хэзээ ч таарахгүй
  socket.on('report', () => {
    const p = partner();
    if (!p) return;
    s.blocked.add(p.sid);
    p.blocked.add(s.sid);
    console.log(`report: ${s.sid.slice(0, 6)} reported ${p.sid.slice(0, 6)}`);
    unpair(s);
    socket.emit('reported');
  });

  socket.on('stop', () => {
    removeFromQueue(s.sid);
    unpair(s);
    socket.emit('stopped');
  });

  socket.on('message', (text) => {
    if (typeof text !== 'string') return;
    text = text.trim().slice(0, MAX_LEN);
    if (!text) return;

    const now = Date.now();
    stamps = stamps.filter((t) => now - t < 1000);
    if (stamps.length >= MSG_PER_SEC) return;
    stamps.push(now);

    deliver(partner(), 'message', text);
  });

  socket.on('image', (data, ack) => {
    const done = (r) => typeof ack === 'function' && ack(r);
    if (!Buffer.isBuffer(data) || data.length > MAX_IMAGE) return done({ ok: false, error: 'Зураг хэт том байна' });
    const type = imageType(data);
    if (!type) return done({ ok: false, error: 'Зөвхөн JPG, PNG, WEBP зураг' });

    const now = Date.now();
    if (now - lastImage < IMAGE_GAP_MS) return done({ ok: false, error: 'Түр хүлээгээд дахин явуулна уу' });

    const p = partner();
    if (!p) return done({ ok: false, error: 'Холбогдсон хүн алга' });

    lastImage = now;
    deliver(p, 'image', { type, data });
    done({ ok: true });
  });

  let lastVoice = 0;
  socket.on('voice', (msg, ack) => {
    const done = (r) => typeof ack === 'function' && ack(r);
    const data = msg && msg.data;
    if (!Buffer.isBuffer(data) || data.length > MAX_VOICE) return done({ ok: false, error: 'Дуут мессеж хэт урт байна' });
    const type = audioType(data);
    if (!type) return done({ ok: false, error: 'Дууны формат танигдсангүй' });

    const now = Date.now();
    if (now - lastVoice < 1000) return done({ ok: false, error: 'Түр хүлээгээд дахин явуулна уу' });

    const p = partner();
    if (!p) return done({ ok: false, error: 'Холбогдсон хүн алга' });

    let duration = Number(msg.duration);
    if (!Number.isFinite(duration)) duration = 0;
    duration = Math.max(0, Math.min(MAX_VOICE_SEC, Math.round(duration)));

    lastVoice = now;
    deliver(p, 'voice', { type, data, duration });
    done({ ok: true });
  });

  socket.on('ice', async (_, ack) => {
    if (typeof ack !== 'function') return;
    if (!partner()) return ack({ iceServers: STUN }); // зөвхөн чатлаж байгаа хүнд TURN эрх өгнө
    ack({ iceServers: await getIceServers() });
  });

  let signalStamps = [];
  socket.on('call', (msg) => {
    if (!msg || !CALL_TYPES.has(msg.type)) return;
    if (JSON.stringify(msg).length > MAX_SIGNAL) return;
    const now = Date.now();
    signalStamps = signalStamps.filter((t) => now - t < 1000);
    if (signalStamps.length >= 50) return;
    signalStamps.push(now);
    const p = partner();
    if (isOnline(p)) p.socket.emit('call', msg);
  });

  socket.on('typing', (on) => {
    const p = partner();
    if (isOnline(p)) p.socket.emit('typing', !!on);
  });

  // хэрэглэгч өөрөө хаасан (таб хаах, «гарах»)
  socket.on('leave', () => destroy(s));

  socket.on('disconnect', () => {
    if (s.socket !== socket || !sessions.has(s.sid)) return; // аль хэдийн шинэ socket-оор холбогдсон
    removeFromQueue(s.sid);
    const p = partner();
    if (isOnline(p)) p.socket.emit('partner-away', GRACE_MS);
    clearTimeout(s.timer);
    s.timer = setTimeout(() => destroy(s), GRACE_MS);
  });
});

server.listen(PORT, () => {
  console.log(`Amo Chat:http://localhost:${PORT}`);
});
