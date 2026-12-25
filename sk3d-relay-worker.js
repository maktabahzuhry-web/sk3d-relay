/**
 * StudioKarya 3D — sk3d-relay-worker.js (v6 — 12 Pemain, Anti-Cheat, Match Ronde, Avatar Sync, Cloud Save & Thumbnail Katalog)
 * Cloudflare Worker + SQLite Durable Object (Free Plan compatible).
 *
 * Endpoints:
 *  - GET    /health                        -> Status server (version: 6, maxPlayers: 12)
 *  - WS     /ws?room=ABCD                  -> Relay mabar real-time maks. 12 pemain (anti-spoof, speed check, match state, cosmetics)
 *  - GET    /leaderboard?room=ABCD         -> Ambil Top 10 skor room
 *  - POST   /leaderboard?room=ABCD         -> Kirim skor { name, score, sid } (tervalidasi & anti-lonjakan)
 *  - GET    /room-state?room=ABCD          -> Ambil peta tersimpan room
 *  - POST   /room-state?room=ABCD          -> Simpan snapshot peta room (JSON valid, maks. 100 KB)
 *  - GET    /projects?user=HANDLE          -> Daftar proyek cloud milik kreator (metadata saja)
 *  - GET    /project?user=HANDLE&id=ID     -> Ambil JSON proyek cloud kreator
 *  - POST   /project?user=HANDLE           -> Simpan/update proyek cloud { id, title, pinHash, data } (maks. 100 KB)
 *  - GET    /catalog                       -> Ambil daftar game komunitas (maks. 50)
 *  - POST   /catalog                       -> Terbitkan/remix game komunitas + thumbnail opsional ke katalog global
 */

const MAX_PLAYERS = 12;
const MAX_MSG_BYTES = 1024;
const MAX_STATE_BYTES = 102400; // 100 KB
const MAX_THUMB_LEN = 18000; // ~13 KB base64 image thumbnail
const MAX_SCORE = 1000000;
const MAX_SCORE_JUMP = 2500;
const POS_BOUND = 500;
const MAX_SPEED_MPS = 45;
const TELEPORT_GRACE_DIST = 14;
const CHAT_GAP_MS = 750;
const OTHER_GAP_MS = 180;
const SCORE_COOLDOWN_MS = 2000;
const MAX_PROJECTS_PER_USER = 15;
const MAX_CATALOG_ITEMS = 50;
const ALLOWED_TYPES = new Set([
  'pos', 'chat', 'obj', 'obj_add', 'obj_del', 'obj_upd',
  'leave', 'ping', 'hello', 'match_cmd'
]);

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

function cleanHandle(val) {
  return String(val || 'kreator')
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, '')
    .slice(0, 24) || 'kreator';
}

function cleanId(val, maxLen = 40) {
  return String(val || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, maxLen);
}

function cleanThumb(val) {
  const s = String(val || '').trim();
  if (!s || s.length > MAX_THUMB_LEN) return '';
  if (/^data:image\/(webp|jpeg|png);base64,[a-zA-Z0-9+/=]+$/.test(s)) return s;
  return '';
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
    // socket -> { id, sid, room, lastPos, lastPosAt, lastChatAt, lastOtherAt, warnings, name }
    this.meta = new Map();
    this.lastScoreInfo = new Map();
    this.idOwners = new Map();
    // Authoritative match state for competitive rooms
    this.match = {
      status: 'idle', // idle | running | finished
      mode: 'roleplay',
      startedAt: 0,
      durationSec: 60,
      winner: '',
      finishedAt: 0
    };
  }

  getPosGapMs() {
    return this.sockets.size <= 6 ? 75 : 115;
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
    if (info && info.id && this.idOwners.get(info.id) === ws) {
      this.idOwners.delete(info.id);
    }
    if (notifyLeave && info && info.id) {
      const room = info.room || this.roomCode || '';
      this.broadcast(JSON.stringify({ t: 'leave', id: info.id, room }));
    }
  }

  handleMatchCmd(msg, info) {
    const cmd = String(msg.cmd || '');
    const now = Date.now();
    if (cmd === 'start') {
      const dur = Math.max(15, Math.min(300, Math.floor(Number(msg.durationSec) || 60)));
      const mode = cleanText(msg.mode, 20, 'roleplay').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'roleplay';
      this.match = {
        status: 'running',
        mode,
        startedAt: now,
        durationSec: dur,
        winner: '',
        finishedAt: 0
      };
    } else if (cmd === 'finish') {
      if (this.match.status !== 'running') return;
      const elapsed = (now - this.match.startedAt) / 1000;
      // Guard instant finish spoofing (< 1s)
      if (elapsed < 1.0) return;
      this.match.status = 'finished';
      this.match.winner = cleanText(msg.n || info.name || 'Pemain', 14, 'Pemain');
      this.match.finishedAt = now;
    } else if (cmd === 'reset') {
      this.match = {
        status: 'idle',
        mode: this.match.mode || 'roleplay',
        startedAt: 0,
        durationSec: 60,
        winner: '',
        finishedAt: 0
      };
    } else {
      return;
    }
    this.broadcast(JSON.stringify({ t: 'match', room: info.room, match: this.match, serverNow: now }));
  }

  async handleCreatorProjects(url, request) {
    if (url.pathname === '/projects') {
      const list = (await this.state.storage.get('projects_meta')) || [];
      return jsonResponse({ ok: true, projects: list });
    }

    if (url.pathname === '/project' && request.method === 'GET') {
      const projId = cleanId(url.searchParams.get('id'));
      if (!projId) return jsonResponse({ ok: false, error: 'Parameter id wajib diisi' }, 400);
      const saved = await this.state.storage.get('proj:' + projId);
      if (!saved) return jsonResponse({ ok: false, error: 'Proyek tidak ditemukan' }, 404);
      const { pinHash, ...publicProj } = saved;
      return jsonResponse({ ok: true, project: publicProj, locked: Boolean(pinHash) });
    }

    if (url.pathname === '/project' && request.method === 'POST') {
      const raw = await request.text();
      if (!raw || raw.length > MAX_STATE_BYTES) {
        return jsonResponse(
          { ok: false, error: 'Ukuran proyek kosong atau melebihi 100 KB' },
          raw.length > MAX_STATE_BYTES ? 413 : 400
        );
      }
      let body;
      try {
        body = JSON.parse(raw);
      } catch (_) {
        return jsonResponse({ ok: false, error: 'Payload harus JSON valid' }, 400);
      }
      if (!body || typeof body !== 'object' || !body.data || typeof body.data !== 'object') {
        return jsonResponse({ ok: false, error: 'Field data proyek wajib berupa objek JSON' }, 400);
      }

      const title = cleanText(body.title || body.data.name, 40, 'Game 3D');
      const projId = cleanId(body.id) || ('prj_' + Date.now().toString(36));
      const pinHash = cleanId(body.pinHash, 64);
      const genre = cleanText(body.genre, 16, 'lainnya').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'lainnya';
      const mode = cleanText(body.mode || body.data.gameMode, 20, 'roleplay').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'roleplay';
      const desc = cleanText(body.desc, 160, '');

      const existing = await this.state.storage.get('proj:' + projId);
      if (existing && existing.pinHash && existing.pinHash !== pinHash) {
        return jsonResponse({ ok: false, error: 'PIN Kreator salah untuk memperbarui proyek ini' }, 403);
      }

      const updatedAt = new Date().toISOString();
      const record = {
        id: projId,
        title,
        genre,
        mode,
        desc,
        updatedAt,
        pinHash: pinHash || (existing ? existing.pinHash : ''),
        data: body.data
      };
      await this.state.storage.put('proj:' + projId, record);

      const metaList = (await this.state.storage.get('projects_meta')) || [];
      const filtered = metaList.filter((m) => m.id !== projId);
      filtered.unshift({
        id: projId,
        title,
        genre,
        mode,
        desc,
        updatedAt,
        locked: Boolean(record.pinHash),
        bytes: raw.length
      });
      await this.state.storage.put('projects_meta', filtered.slice(0, MAX_PROJECTS_PER_USER));

      return jsonResponse({ ok: true, id: projId, title, updatedAt, bytes: raw.length });
    }

    return jsonResponse({ ok: false, error: 'Endpoint proyek tidak dikenal' }, 404);
  }

  async fetch(request) {
    const url = new URL(request.url);
    const upgradeHeader = request.headers.get('Upgrade') || '';
    const rawRoom = (url.searchParams.get('room') || '').toUpperCase();
    const sanitizedRoom = rawRoom.replace(/[^A-Z0-9]/g, '').slice(0, 6);
    if (sanitizedRoom) this.roomCode = sanitizedRoom;

    if (url.pathname === '/projects' || url.pathname === '/project') {
      return this.handleCreatorProjects(url, request);
    }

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
        const prev = this.lastScoreInfo.get(key) || { ts: 0, score: 0 };
        if (now - prev.ts < SCORE_COOLDOWN_MS) {
          return jsonResponse({ ok: false, error: 'Terlalu cepat, tunggu sebentar sebelum kirim skor lagi' }, 429);
        }
        if (prev.ts > 0 && (now - prev.ts) < 30000 && score - prev.score > MAX_SCORE_JUMP) {
          return jsonResponse({ ok: false, error: 'Lonjakan skor tidak wajar terdeteksi' }, 400);
        }
        this.lastScoreInfo.set(key, { ts: now, score: Math.max(prev.score, score) });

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

    if (url.pathname === '/room-state') {
      if (request.method === 'POST') {
        const raw = await request.text();
        if (!raw || raw.length > MAX_STATE_BYTES) {
          return jsonResponse(
            { ok: false, error: 'Ukuran peta kosong atau melebihi 100 KB' },
            raw.length > MAX_STATE_BYTES ? 413 : 400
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
        const userHandle = cleanHandle(body.userHandle || author);
        const genre = cleanText(body.genre, 16, 'lainnya').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'lainnya';
        const mode = cleanText(body.mode, 20, 'roleplay').toLowerCase().replace(/[^a-z0-9_-]/g, '') || 'roleplay';
        const desc = cleanText(body.desc, 160, '');
        const cloudProjectId = cleanId(body.cloudProjectId, 40);
        const remixFrom = cleanId(body.remixFrom, 40);
        const thumb = cleanThumb(body.thumb);

        const entry = {
          id: 'cat_' + Date.now().toString(36),
          title,
          author,
          userHandle,
          genre,
          mode,
          desc,
          cloudProjectId,
          remixFrom,
          thumb,
          publishedAt: new Date().toISOString().slice(0, 10)
        };

        const list = (await this.state.storage.get('catalog')) || [];
        const filtered = list.filter(
          (item) => !(item.title.toLowerCase() === title.toLowerCase() && item.author.toLowerCase() === author.toLowerCase())
        );
        filtered.unshift(entry);
        const capped = filtered.slice(0, MAX_CATALOG_ITEMS);
        await this.state.storage.put('catalog', capped);
        return jsonResponse({ ok: true, entry, catalog: capped });
      }

      const list = (await this.state.storage.get('catalog')) || [];
      return jsonResponse({ ok: true, catalog: list });
    }

    if (upgradeHeader.toLowerCase() !== 'websocket') {
      return jsonResponse({ ok: true, players: this.sockets.size, max: MAX_PLAYERS, match: this.match });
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
      sid: null,
      name: 'Pemain',
      room: sanitizedRoom || this.roomCode || 'LOBBY',
      lastPos: null,
      lastPosAt: 0,
      lastChatAt: 0,
      lastOtherAt: 0,
      warnings: 0
    });

    try {
      server.send(JSON.stringify({
        t: 'welcome',
        room: sanitizedRoom || this.roomCode || 'LOBBY',
        players: this.sockets.size,
        max: MAX_PLAYERS,
        match: this.match,
        serverNow: Date.now()
      }));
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

      const pktId = msg.id && typeof msg.id === 'string' ? cleanId(msg.id, 32) : '';
      if (pktId) {
        const owner = this.idOwners.get(pktId);
        if (owner && owner !== server) {
          info.warnings += 1;
          return;
        }
        if (!info.id) {
          info.id = pktId;
          this.idOwners.set(pktId, server);
        } else if (info.id !== pktId) {
          return;
        }
      }

      if (msg.sid && typeof msg.sid === 'string') {
        const cleanSid = cleanId(msg.sid, 32);
        if (!info.sid) info.sid = cleanSid;
        else if (info.sid !== cleanSid) return;
      }

      if (msg.n && typeof msg.n === 'string') {
        info.name = cleanText(msg.n, 14, info.name);
      }

      if (msg.room && typeof msg.room === 'string') {
        const cleanRoom = msg.room.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
        if (cleanRoom) info.room = cleanRoom;
      }

      if (type === 'match_cmd') {
        const now = Date.now();
        if (now - info.lastOtherAt < OTHER_GAP_MS) return;
        info.lastOtherAt = now;
        this.handleMatchCmd(msg, info);
        return;
      }

      const now = Date.now();
      let outbound = data;

      if (type === 'pos') {
        if (now - info.lastPosAt < this.getPosGapMs()) return;
        const x = Number(msg.x);
        const y = Number(msg.y);
        const z = Number(msg.z);
        if (!isFiniteInBound(x, POS_BOUND) || !isFiniteInBound(y, POS_BOUND) || !isFiniteInBound(z, POS_BOUND)) {
          return;
        }
        if (info.lastPos) {
          const dtSec = Math.max(0.05, (now - info.lastPos.ts) / 1000);
          const dist = Math.hypot(x - info.lastPos.x, z - info.lastPos.z);
          if (dist > TELEPORT_GRACE_DIST && dist / dtSec > MAX_SPEED_MPS) {
            info.warnings += 1;
            if (info.warnings > 8) {
              try {
                server.send(JSON.stringify({ t: 'warn', code: 'SPEED_LIMIT' }));
              } catch (_) {}
              info.warnings = 0;
            }
            return;
          }
          info.warnings = Math.max(0, info.warnings - 1);
        }
        info.lastPos = { x, y, z, ts: now };
        info.lastPosAt = now;
        if (msg.acc !== undefined) msg.acc = cleanId(msg.acc, 16);
        if (msg.trail !== undefined) msg.trail = cleanId(msg.trail, 16);
        outbound = JSON.stringify(msg);
      } else if (type === 'chat') {
        if (now - info.lastChatAt < CHAT_GAP_MS) return;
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
        version: 6,
        maxPlayers: MAX_PLAYERS
      });
    }

    if (url.pathname === '/catalog') {
      const id = env.GAME_ROOM.idFromName('GLOBAL');
      return env.GAME_ROOM.get(id).fetch(request);
    }

    if (url.pathname === '/projects' || url.pathname === '/project') {
      const userHandle = cleanHandle(url.searchParams.get('user'));
      const id = env.GAME_ROOM.idFromName('USER_' + userHandle);
      return env.GAME_ROOM.get(id).fetch(request);
    }

    if (url.pathname === '/ws' || url.pathname === '/leaderboard' || url.pathname === '/room-state') {
      const rawRoom = (url.searchParams.get('room') || 'LOBBY').toUpperCase();
      const roomCode = rawRoom.replace(/[^A-Z0-9]/g, '').slice(0, 6) || 'LOBBY';
      const id = env.GAME_ROOM.idFromName(roomCode);
      const stub = env.GAME_ROOM.get(id);
      return stub.fetch(request);
    }

    return new Response('Gunakan /health, /ws, /leaderboard, /room-state, /projects, /project, atau /catalog', {
      status: 404,
      headers: CORS
    });
  }
};
