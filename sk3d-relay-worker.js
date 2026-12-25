/**
 * StudioKarya 3D — sk3d-relay-worker.js (v3 — WebSocket 25 Pemain Hemat Kuota + Cloud Leaderboard + Room Save + Katalog)
 * Cloudflare Worker + SQLite Durable Object (Free Plan compatible).
 * Endpoints:
 *  - GET  /health                    -> Status server
 *  - WS   /ws?room=ABCD              -> Relay mabar real-time maks. 25 pemain (adaptive throttle)
 *  - GET  /leaderboard?room=ABCD     -> Ambil Top 10 skor room
 *  - POST /leaderboard?room=ABCD     -> Kirim skor { name, score }
 *  - GET  /room-state?room=ABCD      -> Ambil peta tersimpan room
 *  - POST /room-state?room=ABCD      -> Simpan snapshot peta room (maks 100 KB)
 *  - GET  /catalog                   -> Ambil daftar game komunitas (maks 30)
 *  - POST /catalog                   -> Terbitkan info game komunitas { title, author, genre, mode, desc }
 */

const MAX_PLAYERS = 25;
const MAX_MSG_BYTES = 1024;
const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, Upgrade'
};

export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sockets = new Set();
    this.lastMsgAt = new Map(); // per-socket throttle timestamp
  }

  // Adaptive per-player send gap keeps Free-Plan DO fan-out smooth up to 25 players
  getMinGapMs() {
    const n = this.sockets.size;
    if (n <= 8) return 80;
    if (n <= 16) return 145;
    return 195;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const upgradeHeader = request.headers.get('Upgrade') || '';

    // 1. Cloud Leaderboard (stored in Durable Object SQLite storage)
    if (url.pathname === '/leaderboard') {
      if (request.method === 'POST') {
        const body = await request.json().catch(() => ({}));
        const name = String(body.name || 'Pemain').slice(0, 14);
        const score = Number(body.score) || 0;
        const board = (await this.state.storage.get('leaderboard')) || [];
        const existing = board.find(r => r.name === name);
        if (existing) { if (score > existing.score) existing.score = score; }
        else board.push({ name, score, ts: Date.now() });
        board.sort((a, b) => b.score - a.score);
        const top10 = board.slice(0, 10);
        await this.state.storage.put('leaderboard', top10);
        return new Response(JSON.stringify({ ok: true, leaderboard: top10 }), {
          headers: { 'Content-Type': 'application/json', ...CORS }
        });
      }
      const board = (await this.state.storage.get('leaderboard')) || [];
      return new Response(JSON.stringify({ ok: true, leaderboard: board }), {
        headers: { 'Content-Type': 'application/json', ...CORS }
      });
    }

    // 2. Shared Room Map Save (up to 100 KB JSON)
    if (url.pathname === '/room-state') {
      if (request.method === 'POST') {
        const raw = await request.text();
        if (raw.length > 102400) {
          return new Response(JSON.stringify({ ok: false, error: 'Ukuran peta melebihi 100 KB' }), {
            status: 413, headers: { 'Content-Type': 'application/json', ...CORS }
          });
        }
        await this.state.storage.put('room_state', raw);
        return new Response(JSON.stringify({ ok: true, bytes: raw.length }), {
          headers: { 'Content-Type': 'application/json', ...CORS }
        });
      }
      const saved = (await this.state.storage.get('room_state')) || 'null';
      return new Response(saved, { headers: { 'Content-Type': 'application/json', ...CORS } });
    }

    // 3. Community Catalog Metadata (stored in GLOBAL Durable Object)
    if (url.pathname === '/catalog') {
      if (request.method === 'POST') {
        const body = await request.json().catch(() => ({}));
        const title = String(body.title || '').trim().slice(0, 40);
        if (!title) {
          return new Response(JSON.stringify({ ok: false, error: 'Judul wajib diisi' }), {
            status: 400, headers: { 'Content-Type': 'application/json', ...CORS }
          });
        }
        const entry = {
          id: 'cat_' + Date.now(),
          title,
          author: String(body.author || 'Kreator').trim().slice(0, 24),
          genre: String(body.genre || 'lainnya').slice(0, 16),
          mode: String(body.mode || 'roleplay').slice(0, 20),
          desc: String(body.desc || '').trim().slice(0, 160),
          publishedAt: new Date().toISOString().slice(0, 10)
        };
        const list = (await this.state.storage.get('catalog')) || [];
        list.unshift(entry);
        const capped = list.slice(0, 30);
        await this.state.storage.put('catalog', capped);
        return new Response(JSON.stringify({ ok: true, entry, catalog: capped }), {
          headers: { 'Content-Type': 'application/json', ...CORS }
        });
      }
      const list = (await this.state.storage.get('catalog')) || [];
      return new Response(JSON.stringify({ ok: true, catalog: list }), {
        headers: { 'Content-Type': 'application/json', ...CORS }
      });
    }

    // 4. WebSocket Relay (25-player cap + adaptive throttle)
    if (upgradeHeader.toLowerCase() !== 'websocket') {
      return new Response(
        JSON.stringify({ ok: true, players: this.sockets.size, max: MAX_PLAYERS }),
        { headers: { 'Content-Type': 'application/json', ...CORS } }
      );
    }

    if (this.sockets.size >= MAX_PLAYERS) {
      return new Response(`Room penuh (maksimal ${MAX_PLAYERS} pemain).`, { status: 403, headers: CORS });
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    server.accept();
    this.sockets.add(server);

    const cleanup = () => {
      this.sockets.delete(server);
      this.lastMsgAt.delete(server);
    };

    server.addEventListener('message', (event) => {
      const data = typeof event.data === 'string' ? event.data : '';
      if (!data || data.length > MAX_MSG_BYTES) return;

      // Never throttle chat, leave, or object sync packets — only high-frequency pos updates
      const isPos = data.includes('"t":"pos"');
      if (isPos) {
        const now = Date.now();
        const prev = this.lastMsgAt.get(server) || 0;
        if (now - prev < this.getMinGapMs()) return;
        this.lastMsgAt.set(server, now);
      }

      for (const peer of this.sockets) {
        if (peer !== server) {
          try { peer.send(data); } catch (_) {
            this.sockets.delete(peer);
            this.lastMsgAt.delete(peer);
          }
        }
      }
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
      return new Response(
        JSON.stringify({ status: 'ok', service: 'StudioKarya 3D Relay', version: 3, maxPlayers: MAX_PLAYERS }),
        { headers: { 'Content-Type': 'application/json', ...CORS } }
      );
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

    return new Response('Gunakan /health, /ws, /leaderboard, /room-state, atau /catalog', { status: 404, headers: CORS });
  }
};
