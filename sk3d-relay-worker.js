/**
 * StudioKarya 3D — sk3d-relay-worker.js (v4 — 12 Pemain, Anti-Spam, Validasi JSON, Ghost-Cleanup)
 * Cloudflare Worker + SQLite Durable Object (Free Plan compatible).
 *
 * Endpoints:
 *  - GET  /health                    -> Status server (version: 4, maxPlayers: 12)
 *  - WS   /ws?room=ABCD              -> Relay mabar real-time maks. 12 pemain (adaptive throttle + sanitasi)
 *  - GET  /leaderboard?room=ABCD     -> Ambil Top 10 skor room
 *  - POST /leaderboard?room=ABCD     -> Kirim skor { name, score } (tervalidasi & anti-spam)
 *  - GET  /room-state?room=ABCD      -> Ambil peta tersimpan room
 *  - POST /room-state?room=ABCD      -> Simpan snapshot peta room (JSON valid, maks. 100 KB)
 *  - GET  /catalog                   -> Ambil daftar game komunitas (maks. 30)
 *  - POST /catalog                   -> Terbitkan/perbarui game komunitas { title, author, genre, mode, desc }
 */

const MAX_PLAYERS = 12;
const MAX_MSG_BYTES = 1024;
const MAX_ROOM_STATE_BYTES = 102400; // 100 KB
const MAX_SCORE = 1000000;
const POS_BOUND = 500;
const CHAT_GAP_MS = 750;
const OTHER_GAP_MS = 180;
const SCORE_COOLDOWN_MS = 2000;
const ALLOWED_TYPES = new Set(['pos', 'chat', 'obj', 'obj_add', 'obj_del', 'obj_upd', 'leave', 'ping', 'hello']);

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, Upgrade'
};

function jsonResponse(payload, status = 200) {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'Content-Type': 'application/json', ...CORS }
  });
}

function cleanText(val, maxLen, fallback = '') {
  const s = String(val ?? '').replace(/[\u0000-\u001F\u007F<>]/g, '').trim();
  return (s || fallback).slice(0, maxLen);
}

function isFiniteInBound(n, bound) {
  return typeof n === 'number' && Number.isFinite(n) && Math.abs(n) <= bound;
}

export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.roomCode = '';
    this.sockets = new Set();
    this.meta = new Map(); // socket -> { id, room, lastPosAt, lastChatAt, lastOtherAt }
    this.lastScoreAt = new Map(); // playerKey -> timestamp
  }

  // Adaptive send gap tailored for up to 12 players on Free-Plan Durable Object
  getPosGapMs() {
    const n = this.sockets.size;
    if (n <= 6) return 75;
    return 115;
  }

  broadcast(data, excludeSocket = null) {
    for (const peer of this.sockets) {
      if (peer === excludeSocket) continue;
      try {
        peer.send(data);
      } catch (_) {
        this.removeSocket(peer, false);
      }
    }
  }

  removeSocket(ws, notifyLeave = true) {
    const info = this.meta.get(ws);
    this.sockets.delete(ws);
    this.meta.delete(ws);
    if (notifyLeave && info && info.id) {
      const room = info.room || this.roomCode || '';
      this.broadcast(JSON.stringify({ t: 'leave', id: info.id, room }));
    }
  }

  async fetch(request) {
    const url = new URL(request.url);
    const upgradeHeader = request.headers.get('Upgrade') || '';
    const rawRoom = (url.searchParams.get('room') || '').toUpperCase();
    const sanitizedRoom = rawRoom.replace(/[^A-Z0-9]/g, '').slice(0, 6);
    if (sanitizedRoom) this.roomCode = sanitizedRoom;

    // 1. Cloud Leaderboard (stored in Durable Object SQLite storage)
    if (url.pathname === '/leaderboard') {
      if (request.method === 'POST') {
        const body = await request.json().catch(() => null);
        if (!body || typeof body !== 'object') {
          return jsonResponse({ ok: false, error: 'Payload JSON tidak valid' }, 400);
        }

        const name = cleanText(body.name, 14, 'Pemain');
        const rawScore = Number(body.score);
        if (!Number.isFinite(rawScore) || rawScore < 0 || rawScore > MAX_SCORE) {
          return jsonResponse({ ok: false, error: `Skor harus 0 sampai ${MAX_SCORE}` }, 400);
        }
        const score = Math.floor(rawScore);

        const now = Date.now();
        const key = name.toLowerCase();
        const prevSubmit = this.lastScoreAt.get(key) || 0;
        if (now - prevSubmit < SCORE_COOLDOWN_MS) {
          return jsonResponse({ ok: false, error: 'Terlalu cepat, tunggu sebentar sebelum kirim skor lagi' }, 429);
        }
        this.lastScoreAt.set(key, now);

        const board = (await this.state.storage.get('leaderboard')) || [];
        const existing = board.find((r) => r.name === name);
        if (existing) {
          if (score > existing.score) {
            existing.score = score;
            existing.ts = now;
          }
        } else {
          board.push({ name, score, ts: now });
        }
        board.sort((a, b) => b.score - a.score || a.ts - b.ts);
        const top10 = board.slice(0, 10);
        await this.state.storage.put('leaderboard', top10);
        return jsonResponse({ ok: true, leaderboard: top10 });
      }

      const board = (await this.state.storage.get('leaderboard')) || [];
      return jsonResponse({ ok: true, leaderboard: board });
    }

    // 2. Shared Room Map Save (validated JSON, up to 100 KB)
    if (url.pathname === '/room-state') {
      if (request.method === 'POST') {
        const raw = await request.text();
        if (!raw || raw.length > MAX_ROOM_STATE_BYTES) {
          return jsonResponse(
            { ok: false, error: 'Ukuran peta kosong atau melebihi 100 KB' },
            raw.length > MAX_ROOM_STATE_BYTES ? 413 : 400
          );
        }
        try {
          JSON.parse(raw);
        } catch (_) {
          return jsonResponse({ ok: false, error: 'Format snapshot peta harus JSON valid' }, 400);
        }
        await this.state.storage.put('room_state', raw);
        return jsonResponse({ ok: true, bytes: raw.length, updatedAt: Date.now() });
      }

      const saved = (await this.state.storage.get('room_state')) || 'null';
      return new Response(saved, { headers: { 'Content-Type': 'application/json', ...CORS } });
    }

    // 3. Community Catalog Metadata (stored in GLOBAL Durable Object)
    if (url.pathname === '/catalog') {
      if (request.method === 'POST') {
        const body = await request.json().catch(() => null);
        if (!body || typeof body !== 'object') {
          return jsonResponse({ ok: false, error: 'Payload JSON tidak valid' }, 400);
        }

        const title = cleanText(body.title, 40);
        if (!title) {
          return jsonResponse({ ok: false, error: 'Judul wajib diisi' }, 400);
        }

        const author = cleanText(body.author, 24, 'Kreator');
        const genre = cleanText(body.genre, 16, 'lainnya').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'lainnya';
        const mode = cleanText(body.mode, 20, 'roleplay').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'roleplay';
        const desc = cleanText(body.desc, 160, '');
        const entry = {
          id: 'cat_' + Date.now(),
          title,
          author,
          genre,
          mode,
          desc,
          publishedAt: new Date().toISOString().slice(0, 10)
        };

        const list = (await this.state.storage.get('catalog')) || [];
        const filtered = list.filter(
          (item) => !(item.title.toLowerCase() === title.toLowerCase() && item.author.toLowerCase() === author.toLowerCase())
        );
        filtered.unshift(entry);
        const capped = filtered.slice(0, 30);
        await this.state.storage.put('catalog', capped);
        return jsonResponse({ ok: true, entry, catalog: capped });
      }

      const list = (await this.state.storage.get('catalog')) || [];
      return jsonResponse({ ok: true, catalog: list });
    }

    // 4. WebSocket Relay (12-player cap + adaptive throttle + JSON validation)
    if (upgradeHeader.toLowerCase() !== 'websocket') {
      return jsonResponse({ ok: true, players: this.sockets.size, max: MAX_PLAYERS });
    }

    if (this.sockets.size >= MAX_PLAYERS) {
      return jsonResponse(
        { ok: false, code: 'ROOM_FULL', error: `Room penuh (maksimal ${MAX_PLAYERS} pemain).`, max: MAX_PLAYERS },
        403
      );
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    server.accept();

    this.sockets.add(server);
    this.meta.set(server, {
      id: null,
      room: sanitizedRoom || this.roomCode || 'LOBBY',
      lastPosAt: 0,
      lastChatAt: 0,
      lastOtherAt: 0
    });

    try {
      server.send(JSON.stringify({ t: 'welcome', room: sanitizedRoom || this.roomCode || 'LOBBY', players: this.sockets.size, max: MAX_PLAYERS }));
    } catch (_) {
      this.removeSocket(server, false);
      return new Response(null, { status: 101, webSocket: client });
    }

    const cleanup = () => this.removeSocket(server, true);

    server.addEventListener('message', (event) => {
      const data = typeof event.data === 'string' ? event.data : '';
      if (!data || data.length > MAX_MSG_BYTES) return;

      let msg;
      try {
        msg = JSON.parse(data);
      } catch (_) {
        return;
      }
      if (!msg || typeof msg !== 'object') return;

      const type = String(msg.t || '');
      if (!ALLOWED_TYPES.has(type)) return;

      const info = this.meta.get(server);
      if (!info) return;

      if (type === 'ping') {
        try {
          server.send(JSON.stringify({ t: 'pong', room: info.room, players: this.sockets.size, max: MAX_PLAYERS }));
        } catch (_) {
          this.removeSocket(server, true);
        }
        return;
      }

      if (msg.id && typeof msg.id === 'string') {
        info.id = cleanText(msg.id, 32, '');
      }
      if (msg.room && typeof msg.room === 'string') {
        const cleanRoom = msg.room.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
        if (cleanRoom) info.room = cleanRoom;
      }

      const now = Date.now();
      let outbound = data;

      if (type === 'pos') {
        if (now - info.lastPosAt < this.getPosGapMs()) return;
        if (
          ('x' in msg && !isFiniteInBound(Number(msg.x), POS_BOUND)) ||
          ('y' in msg && !isFiniteInBound(Number(msg.y), POS_BOUND)) ||
          ('z' in msg && !isFiniteInBound(Number(msg.z), POS_BOUND))
        ) {
          return;
        }
        info.lastPosAt = now;
      } else if (type === 'chat') {
        if (now - info.lastChatAt < CHAT_GAP_MS) return;
        // Compatible with engine-multiplayer.js (`m`) and optional `text` field
        const rawChat = msg.m !== undefined ? msg.m : msg.text;
        const sanitized = cleanText(rawChat, 120, '');
        if (!sanitized) return;
        msg.m = sanitized;
        if (msg.text !== undefined) msg.text = sanitized;
        outbound = JSON.stringify(msg);
        info.lastChatAt = now;
      } else if (type !== 'leave') {
        if (now - info.lastOtherAt < OTHER_GAP_MS) return;
        info.lastOtherAt = now;
      }

      this.broadcast(outbound, server);
    });

    server.addEventListener('close', cleanup);
    server.addEventListener('error', cleanup);

    return new Response(null, { status: 101, webSocket: client });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { headers: CORS });

    if (url.pathname === '/' || url.pathname === '/health') {
      return jsonResponse({
        status: 'ok',
        service: 'StudioKarya 3D Relay',
        version: 4,
        maxPlayers: MAX_PLAYERS
      });
    }

    if (url.pathname === '/catalog') {
      const id = env.GAME_ROOM.idFromName('GLOBAL');
      return env.GAME_ROOM.get(id).fetch(request);
    }

    if (url.pathname === '/ws' || url.pathname === '/leaderboard' || url.pathname === '/room-state') {
      const rawRoom = (url.searchParams.get('room') || 'LOBBY').toUpperCase();
      const roomCode = rawRoom.replace(/[^A-Z0-9]/g, '').slice(0, 6) || 'LOBBY';
      const id = env.GAME_ROOM.idFromName(roomCode);
      const stub = env.GAME_ROOM.get(id);
      return stub.fetch(request);
    }

    return new Response('Gunakan /health, /ws, /leaderboard, /room-state, atau /catalog', {
      status: 404,
      headers: CORS
    });
  }
};
