const path = require('path');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_LEN = 1000;      // нэг мессежийн дээд урт
const MSG_PER_SEC = 5;     // спамаас хамгаалах
const MIN_AGE = 18;
const MAX_AGE = 99;
const AGE_RANGE = 5;       // эхлээд ±5 насны зөрүүтэй хүн хайна

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
const server = http.createServer(app);
const io = new Server(server);

// хүлээж байгаа хүмүүс: { id, age, gender }
let waiting = [];
// socket id -> хамтрагчийн socket id
const partners = new Map();

const OPPOSITE = { male: 'female', female: 'male' };

function broadcastOnline() {
  io.emit('online', io.engine.clientsCount);
}

function removeFromQueue(id) {
  waiting = waiting.filter((w) => w.id !== id);
}

function leavePartner(socket, reason) {
  const pid = partners.get(socket.id);
  if (!pid) return;
  partners.delete(socket.id);
  partners.delete(pid);
  const p = io.sockets.sockets.get(pid);
  if (p) p.emit('partner-left', reason);
}

function pickRandom(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function findPartner(socket) {
  const me = socket.data.profile;
  if (!me) return socket.emit('need-profile');

  leavePartner(socket, 'next');
  removeFromQueue(socket.id);

  // хаагдсан эсвэл аль хэдийн хосолсон хүмүүсийг цэвэрлэнэ
  waiting = waiting.filter(
    (w) => io.sockets.sockets.has(w.id) && !partners.has(w.id)
  );

  const want = OPPOSITE[me.gender];
  let candidates = waiting.filter((w) => w.gender === want && w.id !== socket.id);
  // саяын хүнтэйгээ дахин таарахгүй, өөр хүн байвал
  const fresh = candidates.filter((w) => w.id !== socket.data.lastPartner);
  if (fresh.length) candidates = fresh;
  const close = candidates.filter((w) => Math.abs(w.age - me.age) <= AGE_RANGE);
  const pick = close.length ? pickRandom(close) : candidates.length ? pickRandom(candidates) : null;

  if (!pick) {
    waiting.push({ id: socket.id, age: me.age, gender: me.gender });
    socket.emit('waiting');
    return;
  }

  removeFromQueue(pick.id);
  const p = io.sockets.sockets.get(pick.id);
  partners.set(socket.id, p.id);
  partners.set(p.id, socket.id);
  socket.data.lastPartner = p.id;
  p.data.lastPartner = socket.id;
  socket.emit('matched', p.data.profile);
  p.emit('matched', me);
}

io.on('connection', (socket) => {
  broadcastOnline();
  let stamps = [];

  socket.on('profile', (data, ack) => {
    const age = parseInt(data && data.age, 10);
    const gender = data && data.gender;
    if (!Number.isInteger(age) || age < MIN_AGE || age > MAX_AGE) {
      return ack && ack({ ok: false, error: `Нас ${MIN_AGE}-${MAX_AGE} хооронд байх ёстой` });
    }
    if (!OPPOSITE[gender]) {
      return ack && ack({ ok: false, error: 'Хүйсээ сонгоно уу' });
    }
    socket.data.profile = { age, gender };
    ack && ack({ ok: true });
  });

  socket.on('find', () => findPartner(socket));

  socket.on('stop', () => {
    removeFromQueue(socket.id);
    leavePartner(socket, 'stop');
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

    const pid = partners.get(socket.id);
    const p = pid && io.sockets.sockets.get(pid);
    if (p) p.emit('message', text);
  });

  socket.on('typing', (on) => {
    const pid = partners.get(socket.id);
    const p = pid && io.sockets.sockets.get(pid);
    if (p) p.emit('typing', !!on);
  });

  socket.on('disconnect', () => {
    removeFromQueue(socket.id);
    leavePartner(socket, 'disconnect');
    broadcastOnline();
  });
});

server.listen(PORT, () => {
  console.log(`Random chat: http://localhost:${PORT}`);
});
