# Jambi Legends — Server Multiplayer

Pertempuran real-time **tidak bisa** dijalankan Google Apps Script. Server kecil ini (Node.js + WebSocket, **tanpa dependensi npm**) yang menghubungkan pemain. Apps Script tetap dipakai untuk login, progres, leaderboard, dan mencatat hasil.

## 1. Jalankan server
```bash
node server.js            # butuh Node.js 18+ ; port default 8080
```
Variabel lingkungan (opsional): `PORT`, `MP_TOKEN` (token rahasia), `ALLOWED_ORIGINS` (mis. `.googleusercontent.com,.google.com`).
Cek: buka `http://localhost:8080/health` → `{"ok":true,...}`.

## 2. Hosting (wajib `wss://` karena Apps Script memakai https)
- **Render / Railway / Fly.io / Koyeb**: buat *Web Service* dari folder ini, Build: kosong, Start: `node server.js`. Mereka memberi URL https → alamat WebSocket-nya `wss://nama-app.onrender.com`. (Paket gratis bisa "tidur" saat sepi; buka `/health` dulu sebelum jam pelajaran.)
- **VPS**: `MP_TOKEN=rahasia PORT=8080 pm2 start server.js`, lalu pasang Caddy/Nginx + sertifikat HTTPS yang meneruskan ke port 8080 (dukung WebSocket).

## 3. Hubungkan ke game
Di spreadsheet, sheet **Pengaturan**:
| Sel | Isi |
|---|---|
| C16 | `wss://alamat-server-anda` |
| C17 | token (sama dengan `MP_TOKEN`; kosongkan bila server tanpa token) |
| C18 | `Ya` / `Tidak` (mengaktifkan multiplayer) |

Lalu pasang `Code.gs` & `index.html` baru, **Deploy → versi baru**. Siswa membuka Jambi Legends → **MULTIPLAYER**.

## Cara main
- **Competitive 1v1 / 3v3 / 5v5**: tim vs tim. Skor tim = kill + 2 × *Soal Kilat* benar (tombol ✋/F). Target 8/20/30 atau waktu habis (4/6 menit).
- **Cooperative Learning**: 2–5 pemain, 3 gelombang monster; setelah tiap gelombang muncul *Gerbang Matematika* — gerbang terbuka bila **semua anggota** menjawab. Host (pembuat room) menjalankan AI monster: **tab host harus tetap terbuka/di depan**.
- Hero diseimbangkan (statistik standar) di arena; toko dinonaktifkan; multiplayer tidak bisa dijeda.
- Poin belajar (maks 40/pertandingan) masuk ke skor peringkat; hasil dicatat di sheet **JL_MP**.

## Catatan teknis
Model peer-trust untuk kelas: damage dihitung di penyerang, pertahanan/kematian di korban; server memvalidasi tim, batas damage, skor, waktu, dan fase gerbang. Bukan anti-cheat tingkat kompetitif.

---

## Versi 2.0 — cepat & tahan banting (server.js / package.json saja)

`index.html` dan `Code.gs` **tidak berubah**; cukup ganti `server.js` dan `package.json`, lalu deploy ulang.

Peningkatan: snapshot 20 Hz (di-encode sekali per room), frame satu-alokasi, snapshot otomatis dilewati untuk koneksi lambat,
batas koneksi per IP & total, validasi frame ketat, timeout hello/handshake, pembersihan room usang, shutdown halus saat deploy (SIGTERM),
dan endpoint pemantauan `/health` serta `/metrics`.

Variabel lingkungan baru (opsional): `HOST`, `SNAP_MS` (30–200, default 50), `MAX_ROOMS` (300), `MAX_CLIENTS` (800),
`MAX_PER_IP` (80 — cukup untuk satu kelas di satu WiFi), `TRUST_PROXY` (1), `LOG_LEVEL` (info|warn|silent).
Variabel lama tetap: `PORT`, `MP_TOKEN`, `ALLOWED_ORIGINS`.

Cek kesehatan: buka `https://DOMAIN-ANDA/metrics` — `lagMs` yang rendah (< 20) berarti server lancar.
