/**
 * StudioKarya 3D — sk3d-relay-worker.js (v1)
 * Cloudflare Worker + Durable Object WebSocket Relay
 * Khusus Mabar Ringan Maksimal 5 Pemain per Room (Gratis di Free Plan Cloudflare).
 *
 * Cara pakai di game:
 *  Isi kolom "Server Online WebSocket" di modal Mabar dengan:
 *  wss://<NAMA-WORKER>.<SUBDOMAIN>.workers.dev/ws
 *
 * Protokol cocok 100% dengan engine-multiplayer.js:
 *  - Query: ?room=ABCD
 *  - Pesan: { t: "pos"|"leave", room, id, n, c, x, y, z, r }
 */

const MAX_PLAYERS = 5;

export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sockets = new Set();
  }

  async fetch(request) {
    const url = new URL(request.url);
    const upgradeHeader = request.headers.get('Upgrade') || '';

    if (upgradeHeader.toLowerCase() !== 'websocket') {
      return new Response(
        JSON.stringify({ ok: true, players: this.sockets.size, max: MAX_PLAYERS }),
        { headers: { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' } }
      );
    }

    // Strict 5-player room cap
    if (this.sockets.size >= MAX_PLAYERS) {
      return new Response('Room penuh (maksimal 5 pemain).', { status: 403 });
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    server.accept();

    this.sockets.add(server);

    const cleanup = () => {
      this.sockets.delete(server);
    };

    server.addEventListener('message', (event) => {
      const data = typeof event.data === 'string' ? event.data : '';
      if (!data || data.length > 512) return; // Guard against oversized packets

      for (const peer of this.sockets) {
        if (peer !== server) {
          try {
            peer.send(data);
          } catch (_) {
            this.sockets.delete(peer);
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

    // CORS preflight
    if (request.method === 'OPTIONS') {
      return new Response(null, {
        headers: {
          'Access-Control-Allow-Origin': '*',
          'Access-Control-Allow-Methods': 'GET, OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type, Upgrade'
        }
      });
    }

    // Quick health check in browser
    if (url.pathname === '/' || url.pathname === '/health') {
      return new Response(
        JSON.stringify({ status: 'ok', service: 'StudioKarya 3D Relay', maxPlayers: MAX_PLAYERS }),
        { headers: { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' } }
      );
    }

    // WebSocket room endpoint: /ws?room=ABCD
    if (url.pathname === '/ws') {
      const rawRoom = (url.searchParams.get('room') || 'LOBBY').toUpperCase();
      const roomCode = rawRoom.replace(/[^A-Z0-9]/g, '').slice(0, 6) || 'LOBBY';
      const id = env.GAME_ROOM.idFromName(roomCode);
      const stub = env.GAME_ROOM.get(id);
      return stub.fetch(request);
    }

    return new Response('Gunakan /health atau /ws?room=KODE', { status: 404 });
  }
};
