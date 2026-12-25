/**
 * StudioKarya 3D — sk3d-relay-worker.js (v2 — WebSocket 5 Pemain + Cloud Leaderboard + Room Save)
 * Cloudflare Worker + SQLite Durable Object (Free Plan compatible).
 * Endpoints:
 *  - GET  /health                    -> Status server
 *  - WS   /ws?room=ABCD              -> Relay mabar real-time maks. 5 pemain
 *  - GET  /leaderboard?room=ABCD     -> Ambil Top 10 skor room
 *  - POST /leaderboard?room=ABCD     -> Kirim skor { name, score }
 *  - GET  /room-state?room=ABCD      -> Ambil peta tersimpan room
 *  - POST /room-state?room=ABCD      -> Simpan snapshot peta room (maks 100 KB)
 */

const MAX_PLAYERS = 5;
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

    // 3. WebSocket Relay (strict 5-player cap)
    if (upgradeHeader.toLowerCase() !== 'websocket') {
      return new Response(
        JSON.stringify({ ok: true, players: this.sockets.size, max: MAX_PLAYERS }),
        { headers: { 'Content-Type': 'application/json', ...CORS } }
      );
    }

    if (this.sockets.size >= MAX_PLAYERS) {
      return new Response('Room penuh (maksimal 5 pemain).', { status: 403 });
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    server.accept();
    this.sockets.add(server);

    const cleanup = () => this.sockets.delete(server);

    server.addEventListener('message', (event) => {
      const data = typeof event.data === 'string' ? event.data : '';
      if (!data || data.length > 1024) return;
      for (const peer of this.sockets) {
        if (peer !== server) {
          try { peer.send(data); } catch (_) { this.sockets.delete(peer); }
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
        JSON.stringify({ status: 'ok', service: 'StudioKarya 3D Relay', version: 2, maxPlayers: MAX_PLAYERS }),
        { headers: { 'Content-Type': 'application/json', ...CORS } }
      );
    }

    if (url.pathname === '/ws' || url.pathname === '/leaderboard' || url.pathname === '/room-state') {
      const rawRoom = (url.searchParams.get('room') || 'LOBBY').toUpperCase();
      const roomCode = rawRoom.replace(/[^A-Z0-9]/g, '').slice(0, 6) || 'LOBBY';
      const id = env.GAME_ROOM.idFromName(roomCode);
      const stub = env.GAME_ROOM.get(id);
      return stub.fetch(request);
    }

    return new Response('Gunakan /health, /ws, /leaderboard, atau /room-state', { status: 404, headers: CORS });
  }
};
