'use strict';
/*
 * JAMBI LEGENDS — Server Multiplayer (Node.js) v2
 * ------------------------------------------------------------------
 * Tanpa dependensi npm. WebSocket (RFC 6455) diimplementasikan sendiri. Node.js >= 18.
 * Protokol 100% kompatibel dengan klien di index.html (tidak perlu mengubah index.html / Code.gs).
 *
 * Peningkatan v2 (cepat, tahan banting, hemat CPU/RAM):
 *   - Snapshot 20 Hz; tiap snapshot di-encode SEKALI per room lalu ditulis ke semua socket
 *     (sebelumnya di-encode ulang untuk setiap penerima).
 *   - Frame dibuat dengan satu alokasi Buffer; parser memakai unmask cepat tanpa alokasi berlebih.
 *   - Snapshot/mobs "droppable": dilewati otomatis bila koneksi pemain lambat (anti-lag menumpuk).
 *   - Token bucket per pemain + batas koneksi per IP (aman untuk WiFi sekolah) + batas total.
 *   - Validasi frame ketat (RSV, opcode, ukuran, mask), batas waktu handshake & hello.
 *   - Heartbeat ping/pong, pembersihan room usang, shutdown halus (SIGTERM/SIGINT) untuk deploy.
 *   - /health dan /metrics (JSON) untuk pemantauan; lag event-loop diukur.
 *
 * Variabel lingkungan (semuanya opsional):
 *   PORT             port HTTP/WebSocket (default 8080)
 *   HOST             alamat bind (default 0.0.0.0)
 *   MP_TOKEN         token rahasia bersama; harus sama dengan sheet Pengaturan!C17
 *   ALLOWED_ORIGINS  akhiran origin yang diizinkan, pisahkan koma (mis. ".googleusercontent.com,.google.com")
 *   SNAP_MS          interval snapshot ms (default 50, rentang 30–200)
 *   MAX_ROOMS        maksimum room (default 300)
 *   MAX_CLIENTS      maksimum koneksi (default 800)
 *   MAX_PER_IP       maksimum koneksi per IP (default 80)
 *   TRUST_PROXY      1 = percayai header X-Forwarded-For (default 1; Render/Railway/Caddy/Nginx)
 *   LOG_LEVEL        info | warn | silent (default info)
 */
const http = require('node:http');
const crypto = require('node:crypto');

// ───────────────────────── konfigurasi ─────────────────────────
function envInt(name, def, lo, hi) {
  const v = parseInt(process.env[name], 10);
  if (!Number.isFinite(v)) return def;
  return Math.min(hi, Math.max(lo, v));
}
const PORT = envInt('PORT', 8080, 1, 65535);
const HOST = process.env.HOST || '0.0.0.0';
const TOKEN = process.env.MP_TOKEN || '';
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean);
const SNAP_MS = envInt('SNAP_MS', 50, 30, 200);
const MAX_ROOMS = envInt('MAX_ROOMS', 300, 1, 5000);
const MAX_CLIENTS = envInt('MAX_CLIENTS', 800, 1, 20000);
const MAX_PER_IP = envInt('MAX_PER_IP', 80, 1, 5000);
const TRUST_PROXY = process.env.TRUST_PROXY !== '0';
const QUIET = process.env.LOG_LEVEL === 'silent';
const WARN_ONLY = process.env.LOG_LEVEL === 'warn';

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_MSG = 16 * 1024;              // pesan masuk maksimum
const DROP_THRESHOLD = 32 * 1024;       // snapshot dilewati bila antrean tulis > 32KB
const KILL_THRESHOLD = 2 * 1024 * 1024; // koneksi dihentikan bila antrean > 2MB
const IDLE_TIMEOUT = 45000;             // tanpa data masuk (termasuk pong) → putus
const HELLO_TIMEOUT = 10000;            // harus mengirim hello ≤ 10 dtk setelah terhubung
const BOUND = { x: 72, z0: -64, z1: 66 };

const startedAt = Date.now();
const stats = { conns: 0, msgsIn: 0, msgsOut: 0, bytesOut: 0, rejected: 0, dropped: 0, errors: 0, lagMs: 0, lagMax: 0 };

// ───────────────────────── util ─────────────────────────
const now = Date.now;
function num(v, d, lo, hi) {
  v = Number(v);
  if (!Number.isFinite(v)) return d;
  if (lo !== undefined && v < lo) return lo;
  if (hi !== undefined && v > hi) return hi;
  return v;
}
const r2 = (v) => Math.round(v * 100) / 100;
function cleanStr(s, n) {
  return String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f<>]/g, '').trim().substring(0, n);
}
function log(...a) { if (!QUIET && !WARN_ONLY) console.log(new Date().toISOString(), ...a); }
function warn(...a) { if (!QUIET) console.warn(new Date().toISOString(), ...a); }

const CODE_CHARS = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
function newCode() {
  for (let t = 0; t < 50; t++) {
    let c = '';
    for (let i = 0; i < 5; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}

// ───────────────────────── WebSocket minimal ─────────────────────────
/** Buat frame server→klien (tanpa mask) dalam satu alokasi. */
function frameText(str) {
  const len = Buffer.byteLength(str);
  const hl = len < 126 ? 2 : (len < 65536 ? 4 : 10);
  const b = Buffer.allocUnsafe(hl + len);
  b[0] = 0x81;
  if (hl === 2) b[1] = len;
  else if (hl === 4) { b[1] = 126; b.writeUInt16BE(len, 2); }
  else { b[1] = 127; b.writeUInt32BE(0, 2); b.writeUInt32BE(len, 6); }
  b.write(str, hl, len, 'utf8');
  return b;
}
function frameCtl(opcode, payload) {
  const n = payload ? Math.min(payload.length, 125) : 0;
  const b = Buffer.allocUnsafe(2 + n);
  b[0] = 0x80 | opcode; b[1] = n;
  if (n) payload.copy(b, 2, 0, n);
  return b;
}
const PING_FRAME = frameCtl(0x9, null);
function closeFrame(code) { const p = Buffer.allocUnsafe(2); p.writeUInt16BE(code, 0); return frameCtl(0x8, p); }
function encode(obj) { return frameText(JSON.stringify(obj)); }

class Conn {
  constructor(socket, ip) {
    this.socket = socket; this.ip = ip;
    this.buf = null; this.frag = null; this.fragLen = 0;
    this.lastRx = now(); this.closed = false; this.closing = false;
    this.onmessage = null; this.onclose = null;
    socket.on('data', (d) => { this.lastRx = now(); this._data(d); });
    socket.on('close', () => this._closed());
    socket.on('error', () => this._closed());
    socket.on('timeout', () => this.terminate());
  }
  _closed() {
    if (this.closed) return;
    this.closed = true;
    if (this.onclose) { try { this.onclose(); } catch (e) { stats.errors++; warn('onclose err', e && e.stack || e); } }
  }
  _data(d) {
    this.buf = this.buf ? Buffer.concat([this.buf, d]) : d;
    if (this.buf.length > MAX_MSG * 2 + 64) return this.fail(1009);
    let b = this.buf, pos = 0;
    while (b.length - pos >= 2) {
      const b0 = b[pos], b1 = b[pos + 1];
      const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f;
      if (b0 & 0x70) return this.fail(1002);                       // RSV harus 0 (tanpa ekstensi)
      if ((b1 & 0x80) === 0) return this.fail(1002);               // klien wajib mask
      let len = b1 & 0x7f, off = pos + 2;
      if (len === 126) { if (b.length - off < 2) break; len = b.readUInt16BE(off); off += 2; }
      else if (len === 127) {
        if (b.length - off < 8) break;
        if (b.readUInt32BE(off) !== 0) return this.fail(1009);
        len = b.readUInt32BE(off + 4); off += 8;
      }
      if (op >= 0x8 && (len > 125 || !fin)) return this.fail(1002); // frame kontrol tidak boleh besar/terpecah
      if (len > MAX_MSG) return this.fail(1009);
      if (b.length - off < 4 + len) break;
      const m0 = b[off], m1 = b[off + 1], m2 = b[off + 2], m3 = b[off + 3];
      const start = off + 4;
      const pl = Buffer.allocUnsafe(len);
      let i = 0;
      for (; i + 3 < len; i += 4) {
        pl[i] = b[start + i] ^ m0; pl[i + 1] = b[start + i + 1] ^ m1;
        pl[i + 2] = b[start + i + 2] ^ m2; pl[i + 3] = b[start + i + 3] ^ m3;
      }
      for (; i < len; i++) pl[i] = b[start + i] ^ ((i & 3) === 0 ? m0 : (i & 3) === 1 ? m1 : (i & 3) === 2 ? m2 : m3);
      pos = start + len;

      if (op === 0x8) { this.close(1000); return; }
      if (op === 0x9) { this._raw(frameCtl(0xA, pl)); continue; }
      if (op === 0xA) continue;
      if (op === 0x1 || op === 0x0) {
        if (op === 0x1) { if (this.frag) return this.fail(1002); this.frag = []; this.fragLen = 0; }
        else if (!this.frag) return this.fail(1002);
        this.frag.push(pl); this.fragLen += len;
        if (this.fragLen > MAX_MSG) return this.fail(1009);
        if (fin) {
          const txt = (this.frag.length === 1 ? this.frag[0] : Buffer.concat(this.frag)).toString('utf8');
          this.frag = null;
          if (this.onmessage) this.onmessage(txt);
          if (this.closed) return;
        }
      } else return this.fail(1003);                               // biner / opcode tak dikenal
    }
    this.buf = pos >= b.length ? null : (pos ? b.subarray(pos) : b);
  }
  _raw(buf) {
    if (this.closed || !this.socket.writable) return false;
    stats.bytesOut += buf.length;
    try { return this.socket.write(buf); } catch (e) { return false; }
  }
  /** Kirim frame yang sudah di-encode. droppable=true → dilewati bila koneksi menumpuk. */
  sendFrame(frame, droppable) {
    if (this.closed || this.closing) return;
    const q = this.socket.writableLength;
    if (droppable && q > DROP_THRESHOLD) { stats.dropped++; return; }
    if (q > KILL_THRESHOLD) return this.terminate();
    stats.msgsOut++;
    this._raw(frame);
  }
  send(obj, droppable) { this.sendFrame(encode(obj), droppable); }
  ping() { this._raw(PING_FRAME); }
  fail(code) { stats.rejected++; this.close(code); }
  close(code) {
    if (this.closed || this.closing) return;
    this.closing = true;
    try { this.socket.write(closeFrame(code || 1000)); this.socket.end(); } catch (e) { /* abaikan */ }
    const t = setTimeout(() => this.terminate(), 500); t.unref();
  }
  terminate() { try { this.socket.destroy(); } catch (e) { /* abaikan */ } this._closed(); }
}

// ───────────────────────── state ─────────────────────────
const rooms = new Map();     // kode → room
const clients = new Set();   // semua pemain terhubung
const perIp = new Map();     // ip → jumlah koneksi
let nextId = 1;

function mkPlayer(conn) {
  return {
    id: nextId++, conn, name: '', kelas: '', kode: '', hero: 0, avatar: 0, room: null, team: 0, host: false, hello: false,
    tokens: 240, tokAt: now(), dmgBudget: 1500, budAt: now(), x: 0, z: 0, a: 0, hp: 1, mh: 1, f: 0, alive: true, st: 0, lastQ: 0, quizzed: false, idx: 0,
    connectedAt: now(), stat: { k: 0, d: 0, ok: 0, bad: 0, mk: 0 },
  };
}
const send = (p, o, drop) => { if (p && p.conn) p.conn.send(o, drop); };
const roomPlayers = (R) => Array.from(R.players.values());
/** Siarkan ke seluruh room: JSON di-encode sekali, dikirim ke semua socket. */
function bcast(R, o, exceptId, drop) {
  const fr = encode(o);
  R.players.forEach((p) => { if (p.id !== exceptId && p.conn) p.conn.sendFrame(fr, drop); });
}

function roomInfo(R) {
  return {
    code: R.code, mode: R.mode, size: R.size, cap: R.cap, phase: R.phase, host: R.host, pub: R.pub,
    players: roomPlayers(R).map((p) => ({ id: p.id, name: p.name, kelas: p.kelas, hero: p.hero, avatar: p.avatar, team: p.team, host: p.id === R.host })),
  };
}
const pushRoom = (R) => bcast(R, { t: 'room', room: roomInfo(R) });
function teamCount(R, t) { let n = 0; R.players.forEach((p) => { if (p.team === t) n++; }); return n; }

function createRoom(p, mode, size, pub) {
  if (rooms.size >= MAX_ROOMS) return send(p, { t: 'err', msg: 'Server penuh, coba lagi nanti.' });
  const code = newCode(); if (!code) return send(p, { t: 'err', msg: 'Gagal membuat kode room.' });
  size = (size === 3 || size === 5) ? size : 1; mode = mode === 'coop' ? 'coop' : 'pvp';
  const R = {
    code, mode, size, cap: mode === 'pvp' ? size * 2 : 5, phase: 'lobby', host: p.id, pub: !!pub, players: new Map(), created: now(),
    score: [0, 0], quiz: [0, 0], endsAt: 0, dur: 0, target: 0, wave: 0, waves: 3, gate: null, seed: 0, startAt: 0, allDeadAt: 0,
  };
  rooms.set(code, R); joinRoom(p, R);
  log('room', code, mode, size, 'oleh', p.name);
}
function joinRoom(p, R) {
  if (R.phase !== 'lobby') return send(p, { t: 'err', msg: 'Pertandingan sudah dimulai.' });
  if (R.players.size >= R.cap) return send(p, { t: 'err', msg: 'Room penuh.' });
  p.room = R; p.team = -1; R.players.set(p.id, p);
  if (R.mode === 'pvp') {
    p.team = teamCount(R, 0) <= teamCount(R, 1) ? 0 : 1;
    if (teamCount(R, p.team) > R.size + 1) p.team = 1 - p.team;
  } else p.team = 0;
  p.stat = { k: 0, d: 0, ok: 0, bad: 0, mk: 0 };
  pushRoom(R);
}
function leaveRoom(p, why) {
  const R = p.room; if (!R) return;
  p.room = null; R.players.delete(p.id);
  if (R.players.size === 0) { rooms.delete(R.code); return; }
  if (R.host === p.id) {
    R.host = R.players.keys().next().value;
    if (R.phase === 'play' && R.mode === 'coop') { endMatch(R, 'host', 'Host keluar — pertandingan co-op dihentikan.'); return; }
  }
  if (R.phase === 'play') {
    bcast(R, { t: 'left', id: p.id, why: why || '' });
    if (R.mode === 'pvp') {
      if (teamCount(R, 0) === 0 || teamCount(R, 1) === 0) { endMatch(R, 'forfeit', 'Tim lawan meninggalkan pertandingan.'); return; }
    }
    if (R.mode === 'coop') checkGate(R);
  }
  pushRoom(R);
}

// ───────────────────────── mulai & akhir pertandingan ─────────────────────────
function startMatch(R) {
  const pl = roomPlayers(R);
  if (R.mode === 'pvp') {
    const a = teamCount(R, 0), b = teamCount(R, 1);
    if (a < 1 || b < 1) return send(R.players.get(R.host), { t: 'err', msg: 'Kedua tim harus punya minimal 1 pemain.' });
    if (a > R.size || b > R.size) return send(R.players.get(R.host), { t: 'err', msg: 'Jumlah pemain per tim melebihi ' + R.size + '.' });
    R.dur = R.size === 1 ? 240 : 360; R.target = R.size === 1 ? 8 : (R.size === 3 ? 20 : 30);
  } else { R.dur = 780; R.target = 0; R.wave = 1; R.waves = 3; }
  const t = now();
  R.phase = 'play'; R.startAt = t; R.endsAt = t + R.dur * 1000; R.score = [0, 0]; R.quiz = [0, 0]; R.gate = null;
  R.seed = crypto.randomInt(1, 1000000); R.allDeadAt = 0;
  const idx = [0, 0];
  pl.forEach((p) => {
    p.alive = true; p.quizzed = false; p.lastQ = 0; p.stat = { k: 0, d: 0, ok: 0, bad: 0, mk: 0 };
    p.dmgBudget = 1500; p.budAt = t; p.idx = idx[p.team]++; p.f = 0; p.hp = 1; p.st = 0;
  });
  bcast(R, {
    t: 'start', mode: R.mode, size: R.size, dur: R.dur, target: R.target, seed: R.seed, host: R.host, waves: R.waves,
    players: pl.map((p) => ({ id: p.id, name: p.name, kelas: p.kelas, hero: p.hero, avatar: p.avatar, team: p.team, idx: p.idx })),
  });
  log('mulai', R.code, R.mode, pl.length, 'pemain');
}

function ptsFor(R, p, win) {
  const s = p.stat;
  let pts = 6 + (win ? 10 : 0) + Math.min(12, s.ok * 3);
  if (R.mode === 'coop') pts = 8 + (win ? 12 : 0) + Math.min(20, s.ok * 4);
  return Math.min(40, Math.round(pts));
}
function endMatch(R, reason, note) {
  if (R.phase !== 'play') return;
  R.phase = 'end';
  let win = null;
  const pl = roomPlayers(R);
  if (R.mode === 'pvp') {
    const sa = R.score[0] + R.quiz[0] * 2, sb = R.score[1] + R.quiz[1] * 2;
    win = sa === sb ? -1 : (sa > sb ? 0 : 1);
    if (reason === 'forfeit') win = teamCount(R, 0) > 0 ? 0 : 1;
  } else win = reason === 'victory' ? 1 : 0;
  const res = pl.map((p) => {
    const w = R.mode === 'pvp' ? (win === p.team) : (win === 1);
    return { id: p.id, name: p.name, team: p.team, k: p.stat.k, d: p.stat.d, ok: p.stat.ok, bad: p.stat.bad, mk: p.stat.mk, pts: ptsFor(R, p, w), win: w };
  });
  bcast(R, { t: 'end', reason, note: note || '', win, score: R.score, quiz: R.quiz, wave: R.wave, res, mode: R.mode });
  log('akhir', R.code, reason, JSON.stringify(R.score));
  R.phase = 'lobby'; R.gate = null;
  R.players.forEach((p) => { p.alive = true; p.quizzed = false; });
  const tm = setTimeout(() => { if (rooms.get(R.code) === R) pushRoom(R); }, 300); tm.unref();
}

// co-op: gerbang matematika
function checkGate(R) {
  if (R.phase !== 'play' || R.mode !== 'coop' || !R.gate) return;
  const need = roomPlayers(R); let done = 0;
  need.forEach((p) => { if (R.gate.done[p.id]) done++; });
  bcast(R, { t: 'gp', done, need: need.length });
  if (need.length && done >= need.length) openNextWave(R);
}
function openNextWave(R) {
  if (!R.gate) return;
  const w = R.gate.n; R.gate = null;
  if (w >= R.waves) return endMatch(R, 'victory', 'Semua gerbang terbuka — Peradaban Jambi terselamatkan!');
  R.wave = w + 1; bcast(R, { t: 'wave', n: R.wave });
}

// ───────────────────────── tick utama (snapshot) ─────────────────────────
let lastTick = now();
const tickTimer = setInterval(() => {
  const t = now();
  const lag = Math.max(0, t - lastTick - SNAP_MS);
  lastTick = t; stats.lagMs = lag; if (lag > stats.lagMax) stats.lagMax = lag;
  rooms.forEach((R) => {
    if (R.phase !== 'play') return;
    const rem = Math.max(0, Math.ceil((R.endsAt - t) / 1000));
    const arr = [];
    R.players.forEach((p) => {
      p.dmgBudget = Math.min(1500, p.dmgBudget + (t - p.budAt) * 0.9); p.budAt = t;
      arr.push([p.id, r2(p.x), r2(p.z), r2(p.a), Math.round(p.hp), Math.round(p.mh), p.f]);
    });
    bcast(R, { t: 'snap', p: arr, rem }, 0, true);
    if (R.mode === 'coop') {
      let alive = 0; R.players.forEach((p) => { if (p.alive) alive++; });
      if (alive === 0) { if (!R.allDeadAt) R.allDeadAt = t; else if (t - R.allDeadAt > 1500) endMatch(R, 'wipe', 'Seluruh tim tumbang bersamaan.'); } else R.allDeadAt = 0;
      if (R.gate && t - R.gate.at > 120000) { R.gate.done = {}; R.players.forEach((p) => { R.gate.done[p.id] = true; }); checkGate(R); }
    }
    if (rem <= 0) endMatch(R, 'time', 'Waktu habis.');
  });
}, SNAP_MS);

// pemeliharaan: heartbeat, hello timeout, GC room
const maintTimer = setInterval(() => {
  const t = now();
  clients.forEach((p) => {
    if (t - p.conn.lastRx > IDLE_TIMEOUT) { p.conn.terminate(); return; }
    if (!p.hello && t - p.connectedAt > HELLO_TIMEOUT) { p.conn.close(1008); return; }
    p.conn.ping();
  });
  rooms.forEach((R, k) => {
    const age = t - R.created;
    const stuck = R.phase === 'play' && t > R.endsAt + 5 * 60 * 1000;
    if ((R.phase === 'lobby' && age > 6 * 3600 * 1000) || stuck) {
      R.players.forEach((p) => { send(p, { t: 'err', msg: 'Room kedaluwarsa.' }); p.room = null; });
      rooms.delete(k);
    }
  });
}, 10000);

// ───────────────────────── pesan ─────────────────────────
function allow(p) {   // token bucket: burst 240, isi ulang 150/detik
  const t = now();
  p.tokens = Math.min(240, p.tokens + (t - p.tokAt) * 0.15); p.tokAt = t;
  if (p.tokens < 1) return false;
  p.tokens -= 1; return true;
}
const EVK = { a: 1, s: 1, mp: 1 };
function spendBudget(p, d) { // anti-cheat damage; true = diizinkan
  const t = now();
  p.dmgBudget = Math.min(1500, p.dmgBudget + (t - p.budAt) * 0.9); p.budAt = t;
  p.dmgBudget -= d; return p.dmgBudget >= 0;
}

function handle(p, m) {
  const R = p.room, t = m.t;
  if (t === 'hello') {
    if (TOKEN && String(m.token || '') !== TOKEN) { send(p, { t: 'err', msg: 'Token multiplayer tidak sesuai.', fatal: true }); return p.conn.close(1008); }
    p.name = cleanStr(m.name, 14) || 'Pemain'; p.kelas = cleanStr(m.kelas, 20); p.kode = cleanStr(m.kode, 40);
    p.hero = num(m.hero, 0, 0, 4) | 0; p.avatar = num(m.avatar, 0, 0, 11) | 0; p.hello = true;
    return send(p, { t: 'welcome', id: p.id, v: 1 });
  }
  if (!p.hello) return;
  if (t === 'ping') return send(p, { t: 'pong', c: m.c });
  if (t === 'list') {
    const out = [];
    rooms.forEach((r) => { if (r.pub && r.phase === 'lobby') out.push({ code: r.code, mode: r.mode, size: r.size, n: r.players.size, cap: r.cap, host: (r.players.get(r.host) || {}).name || '' }); });
    return send(p, { t: 'rooms', list: out.slice(0, 30) });
  }
  if (t === 'create') { if (R) leaveRoom(p); return createRoom(p, m.mode, num(m.size, 1, 1, 5) | 0, !!m.pub); }
  if (t === 'join') {
    const c = cleanStr(m.code, 8).toUpperCase(); const RR = rooms.get(c);
    if (!RR) return send(p, { t: 'err', msg: 'Room "' + c + '" tidak ditemukan.' });
    if (R === RR) return pushRoom(RR);
    if (R) leaveRoom(p);
    return joinRoom(p, RR);
  }
  if (t === 'leave') return leaveRoom(p, 'keluar');
  if (!R) return;
  if (t === 'set' && R.phase === 'lobby') { p.hero = num(m.hero, p.hero, 0, 4) | 0; p.avatar = num(m.avatar, p.avatar, 0, 11) | 0; return pushRoom(R); }
  if (t === 'team' && R.phase === 'lobby' && R.mode === 'pvp') {
    const nt = m.team === 1 ? 1 : 0; if (nt === p.team) return;
    if (teamCount(R, nt) >= R.size) return send(p, { t: 'err', msg: 'Tim itu sudah penuh.' });
    p.team = nt; return pushRoom(R);
  }
  if (t === 'start') { if (R.phase !== 'lobby' || R.host !== p.id) return; return startMatch(R); }
  if (R.phase !== 'play') return;

  switch (t) {
    case 'st': {
      p.x = num(m.x, p.x, -BOUND.x, BOUND.x); p.z = num(m.z, p.z, BOUND.z0, BOUND.z1); p.a = num(m.a, 0, -7, 7);
      p.hp = num(m.hp, 1, 0, 5000); p.mh = num(m.mh, 1, 1, 5000);
      const f = num(m.f, 0, 0, 255) | 0; p.f = f;
      if ((f & 2) !== 0) { if (p.alive && p.st === 0) p.st = 1; }   // kematian dihitung hanya lewat pesan 'died'
      else { p.alive = true; p.st = 0; }
      return;
    }
    case 'ev': {
      if (!EVK[m.k]) return;
      const o = {
        t: 'ev', from: p.id, k: m.k, i: num(m.i, 0, 0, 9) | 0, h: num(m.h, 0, 0, 9) | 0,
        x: r2(num(m.x, 0, -100, 100)), z: r2(num(m.z, 0, -100, 100)), dx: r2(num(m.dx, 0, -1.01, 1.01)), dz: r2(num(m.dz, 0, -1.01, 1.01)),
        tx: r2(num(m.tx, 0, -100, 100)), tz: r2(num(m.tz, 0, -100, 100)),
      };
      if (m.k === 'mp') { if (p.id !== R.host) return; o.s = num(m.s, 10, 1, 40); o.l = num(m.l, 1, 0.1, 5); o.c = cleanStr(m.c, 9); }
      return bcast(R, o, p.id);
    }
    case 'hit': {
      const tg = R.players.get(m.to | 0); if (!tg || tg.id === p.id) return;
      const d = num(m.d, 0, 0, 700), stn = num(m.stun, 0, 0, 3), slw = num(m.slow, 0, 0, 4);
      if (d <= 0 && !(stn || slw)) return;
      if (m.m) { if (R.mode !== 'coop' || p.id !== R.host) return; }          // damage monster → pemain: hanya dari host
      else { if (R.mode !== 'pvp' || tg.team === p.team) return; if (!spendBudget(p, d)) return; }
      return send(tg, { t: 'hit', from: p.id, d: Math.round(d), stun: stn, slow: slw, m: m.m ? 1 : 0 });
    }
    case 'mhit': {
      if (R.mode !== 'coop' || p.id === R.host) return;
      const h = R.players.get(R.host); if (!h) return;
      const d2 = num(m.d, 0, 0, 900); if (d2 <= 0) return;
      if (!spendBudget(p, d2)) return;
      return send(h, { t: 'mhit', from: p.id, id: m.id | 0, d: Math.round(d2), stun: num(m.stun, 0, 0, 3), slow: num(m.slow, 0, 0, 4) });
    }
    case 'mobs':
      if (p.id !== R.host || R.mode !== 'coop' || !Array.isArray(m.m) || m.m.length > 60) return;
      return bcast(R, { t: 'mobs', m: m.m, n: num(m.n, 0, 0, 999) | 0 }, p.id, true);
    case 'mk': {
      if (p.id !== R.host || R.mode !== 'coop') return;
      const kp = R.players.get(m.by | 0); if (kp) kp.stat.mk++;
      return;
    }
    case 'waveclear':
      if (p.id !== R.host || R.mode !== 'coop' || R.gate || (m.n | 0) !== R.wave) return;
      R.gate = { n: R.wave, done: {}, at: now() };
      return bcast(R, { t: 'gate', n: R.wave, total: R.waves, seed: R.seed });
    case 'q': {
      const ok = !!m.ok;
      if (R.mode === 'coop') {
        if (!R.gate || R.gate.done[p.id]) return;
        R.gate.done[p.id] = true; if (ok) p.stat.ok++; else p.stat.bad++;
        return checkGate(R);
      }
      const tn = now(); if (tn - p.lastQ < 25000) return; p.lastQ = tn;
      if (ok) { p.stat.ok++; R.quiz[p.team]++; bcast(R, { t: 'score', s: R.score, q: R.quiz, by: p.id, why: 'quiz' }); } else p.stat.bad++;
      return;
    }
    case 'died': {
      if (!p.alive) return;
      p.alive = false; p.st = 1; p.stat.d++;
      const by = R.players.get(m.by | 0), mobKill = !!m.m;
      if (R.mode === 'pvp' && by && by.team !== p.team) {
        by.stat.k++; R.score[by.team]++;
        bcast(R, { t: 'kf', k: by.id, v: p.id });
        bcast(R, { t: 'score', s: R.score, q: R.quiz, by: by.id, why: 'kill' });
        if (R.score[by.team] >= R.target) endMatch(R, 'target', 'Target skor tercapai.');
      } else bcast(R, { t: 'kf', k: mobKill ? -1 : 0, v: p.id });
      return;
    }
    default:
  }
}

// ───────────────────────── HTTP + upgrade ─────────────────────────
function clientIp(req) {
  if (TRUST_PROXY) {
    const xf = req.headers['x-forwarded-for'];
    if (xf) { const first = String(xf).split(',')[0].trim(); if (first) return first; }
  }
  return req.socket.remoteAddress || '?';
}
function metrics() {
  const mem = process.memoryUsage();
  return {
    ok: true, game: 'jambi-legends-mp', v: 2, uptime: Math.round((now() - startedAt) / 1000),
    rooms: rooms.size, players: clients.size, snapMs: SNAP_MS,
    lagMs: stats.lagMs, lagMax: stats.lagMax, conns: stats.conns, msgsIn: stats.msgsIn, msgsOut: stats.msgsOut,
    kbOut: Math.round(stats.bytesOut / 1024), dropped: stats.dropped, rejected: stats.rejected, errors: stats.errors,
    rssMB: Math.round(mem.rss / 1048576), heapMB: Math.round(mem.heapUsed / 1048576),
  };
}
const server = http.createServer((req, res) => {
  const url = String(req.url || '').split('?')[0];
  const hdr = { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
  if (url === '/health' || url === '/') {
    res.writeHead(200, hdr);
    return res.end(req.method === 'HEAD' ? undefined : JSON.stringify({ ok: true, game: 'jambi-legends-mp', rooms: rooms.size, players: clients.size }));
  }
  if (url === '/metrics') { res.writeHead(200, hdr); return res.end(req.method === 'HEAD' ? undefined : JSON.stringify(metrics())); }
  res.writeHead(404, hdr); res.end('{"ok":false}');
});
server.headersTimeout = 15000; server.requestTimeout = 15000; server.keepAliveTimeout = 5000;
server.maxHeadersCount = 50;

function originAllowed(origin) {
  if (!ORIGINS.length) return true;
  let host = ''; try { host = new URL(origin).hostname; } catch (e) { return false; }
  return ORIGINS.some((o) => host === o.replace(/^\./, '') || host.endsWith(o.startsWith('.') ? o : '.' + o));
}
function reject(socket, code, text) {
  stats.rejected++;
  try { socket.write('HTTP/1.1 ' + code + ' ' + text + '\r\nConnection: close\r\nContent-Length: 0\r\n\r\n'); } catch (e) { /* abaikan */ }
  socket.destroy();
}
let shuttingDown = false;
server.on('upgrade', (req, socket) => {
  socket.on('error', () => {});
  const key = req.headers['sec-websocket-key'], origin = String(req.headers.origin || '').toLowerCase();
  if (shuttingDown) return reject(socket, 503, 'Service Unavailable');
  if (req.method !== 'GET' || !key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') return reject(socket, 400, 'Bad Request');
  if (String(req.headers['sec-websocket-version'] || '') !== '13') return reject(socket, 426, 'Upgrade Required');
  if (!originAllowed(origin)) return reject(socket, 403, 'Forbidden');
  const ip = clientIp(req);
  if (clients.size >= MAX_CLIENTS) return reject(socket, 503, 'Service Unavailable');
  const n = (perIp.get(ip) || 0);
  if (n >= MAX_PER_IP) return reject(socket, 429, 'Too Many Requests');
  perIp.set(ip, n + 1);

  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true); socket.setKeepAlive(true, 20000); socket.setTimeout(0);
  stats.conns++;
  const conn = new Conn(socket, ip), p = mkPlayer(conn); clients.add(p);
  conn.onmessage = (txt) => {
    stats.msgsIn++;
    if (!allow(p)) return;
    let m; try { m = JSON.parse(txt); } catch (e) { return; }
    if (!m || typeof m !== 'object' || typeof m.t !== 'string') return;
    try { handle(p, m); } catch (e) { stats.errors++; warn('handle err', e && e.stack || e); }
  };
  conn.onclose = () => {
    clients.delete(p);
    const left = (perIp.get(ip) || 1) - 1; if (left <= 0) perIp.delete(ip); else perIp.set(ip, left);
    try { leaveRoom(p, 'putus'); } catch (e) { stats.errors++; warn('leave err', e && e.stack || e); }
  };
});
server.on('clientError', (err, socket) => { try { socket.destroy(); } catch (e) { /* abaikan */ } });

server.listen(PORT, HOST, () => {
  log('Jambi Legends MP server v2 aktif di ' + HOST + ':' + PORT + ' | snapshot ' + Math.round(1000 / SNAP_MS) + ' Hz | ' + (TOKEN ? 'token aktif' : 'tanpa token') + (ORIGINS.length ? ' | origin dibatasi' : ''));
});

// ───────────────────────── ketahanan & shutdown ─────────────────────────
process.on('uncaughtException', (e) => { stats.errors++; warn('uncaught', e && e.stack || e); });
process.on('unhandledRejection', (e) => { stats.errors++; warn('unhandledRejection', e && e.stack || e); });
function shutdown(sig) {
  if (shuttingDown) return;
  shuttingDown = true;
  log('menerima', sig, '— mematikan server dengan halus');
  clearInterval(tickTimer); clearInterval(maintTimer);
  clients.forEach((p) => { send(p, { t: 'err', msg: 'Server sedang dimulai ulang. Silakan sambung kembali sebentar lagi.', fatal: false }); p.conn.close(1001); });
  server.close();
  setTimeout(() => process.exit(0), 1500).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
