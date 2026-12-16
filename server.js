import express from 'express';
import { createServer } from 'node:http';
import { Server } from 'socket.io';
import { randomUUID } from 'node:crypto';

const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, { cors: { origin: true } });
app.use(express.static('public'));
app.get('/health', (_req, res) => res.json({ ok: true }));

// In-memory state is intentionally ephemeral. A restart clears the queue and pair history.
const waiting = [];
const sessions = new Map();
const paired = new Set();
const rounds = new Map();
const duration = 300_000;

function pairKey(a, b) { return [a, b].sort().join(':'); }
function cleanup(socketId, notify = true) {
  const s = sessions.get(socketId);
  if (!s) return;
  sessions.delete(socketId);
  const q = waiting.indexOf(socketId);
  if (q >= 0) waiting.splice(q, 1);
  if (!s.room) return;
  const room = rounds.get(s.room);
  if (room) {
    clearTimeout(room.timer);
    rounds.delete(s.room);
    const other = room.players.find(id => id !== socketId);
    if (other && notify) io.to(other).emit('partner-left');
    for (const id of room.players) {
      sessions.delete(id);
      io.sockets.sockets.get(id)?.leave(s.room);
    }
  }
}
function match() {
  for (let i = waiting.length - 1; i >= 0; i--) {
    const s = sessions.get(waiting[i]);
    if (!s || s.status !== 'waiting') waiting.splice(i, 1);
  }
  const candidates = [];
  for (let i = 0; i < waiting.length; i++) {
    for (let j = i + 1; j < waiting.length; j++) {
      const a = sessions.get(waiting[i]), b = sessions.get(waiting[j]);
      if (a.uid !== b.uid && !paired.has(pairKey(a.uid, b.uid))) candidates.push([i, j]);
    }
  }
  if (!candidates.length) return;
  const [i, j] = candidates[Math.floor(Math.random() * candidates.length)];
  const b = waiting.splice(j, 1)[0], a = waiting.splice(i, 1)[0];
  const roomId = randomUUID();
  const startAt = Date.now() + 1500;
  const room = { players: [a, b], startAt, questionsUsed: new Set(), timer: null };
  rounds.set(roomId, room);
  paired.add(pairKey(sessions.get(a).uid, sessions.get(b).uid));
  sessions.set(a, { ...sessions.get(a), status: 'matched', room: roomId });
  sessions.set(b, { ...sessions.get(b), status: 'matched', room: roomId });
  io.sockets.sockets.get(a)?.join(roomId); io.sockets.sockets.get(b)?.join(roomId);
  io.to(a).emit('matched', { roomId, role: 0, startAt });
  io.to(b).emit('matched', { roomId, role: 1, startAt });
  room.timer = setTimeout(() => {
    io.to(roomId).emit('ended', { reason: 'time' });
    for (const id of room.players) { sessions.delete(id); io.sockets.sockets.get(id)?.leave(roomId); }
    rounds.delete(roomId);
  }, Math.max(0, startAt + duration - Date.now()));
  match();
}

io.on('connection', socket => {
  socket.on('join-queue', ({ participantId } = {}) => {
    if (sessions.has(socket.id)) return;
    const uid = typeof participantId === 'string' && /^[a-f0-9-]{20,50}$/i.test(participantId) ? participantId : randomUUID();
    sessions.set(socket.id, { status: 'waiting', uid });
    waiting.push(socket.id); socket.emit('queued'); match();
  });
  socket.on('signal', ({ roomId, data }) => {
    const s = sessions.get(socket.id); const room = rounds.get(roomId);
    if (!s || s.room !== roomId || !room || Date.now() >= room.startAt + duration) return;
    socket.to(roomId).emit('signal', data);
  });
  socket.on('question', ({ roomId, question, index }) => {
    const s = sessions.get(socket.id); const room = rounds.get(roomId);
    if (!s || s.room !== roomId || !room || Date.now() >= room.startAt + duration) return;
    // The server validates the designated asker and only sends the prompt to that participant.
    const elapsed = Date.now() - room.startAt;
    const turn = Math.floor(elapsed / 60_000);
    const asker = turn % 2 === 0 ? 0 : 1;
    if (room.players[asker] !== socket.id || !Number.isInteger(index) || room.questionsUsed.has(index)) return;
    room.questionsUsed.add(index);
    socket.emit('question-private', question);
    socket.to(roomId).emit('question-asked');
  });
  socket.on('leave', () => { cleanup(socket.id); });
  socket.on('disconnect', () => cleanup(socket.id));
});

const port = Number(process.env.PORT || 3000);
httpServer.listen(port, '0.0.0.0', () => console.log(`Farewell listening on ${port}`));
