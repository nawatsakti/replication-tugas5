# Replication Lab

Simulasi interaktif arsitektur replikasi database — **Master–Slave** vs **Master–Master**,
serta mekanisme **Sinkron vs Asinkron** — dengan arsitektur frontend & backend terpisah.

- **Backend** (`/backend`): Node.js + Express + Socket.IO. Menyimpan seluruh state simulasi
  dan logika replikasi (commit, ACK, replication lag, deteksi & resolusi konflik, master
  crash, network partition).
- **Frontend** (`/frontend`): React + Vite. Hanya menampilkan diagram, mengirim aksi
  (tulis data, ganti topologi/mode, dsb) ke backend lewat Socket.IO, dan merender event
  yang dikirim balik (log, animasi paket replikasi, status tiap node).

## Menjalankan secara lokal

Butuh Node.js 18+.

### 1. Jalankan backend

```bash
cd backend
npm install
npm start
```

Backend akan jalan di `http://localhost:4000`.

### 2. Jalankan frontend (di terminal terpisah)

```bash
cd frontend
npm install
npm run dev
```

Frontend akan jalan di `http://localhost:5173` dan otomatis terhubung ke backend
di `http://localhost:4000`.

Kalau backend dijalankan di alamat/port lain, salin `frontend/.env.example` menjadi
`frontend/.env` dan sesuaikan nilai `VITE_BACKEND_URL`.

## Cara pakai

1. Pilih **topologi**: Master–Slave (1 master, 2 replica) atau Master–Master (2 master).
2. Pilih **mode replikasi**: Sinkron atau Asinkron — teks penjelasan di atas diagram akan
   berubah mengikuti kombinasi yang dipilih.
3. Klik salah satu node **master** di diagram untuk memilihnya sebagai target tulis.
4. Isi Key/Value lalu klik **Tulis Data** (atau **🎲 Acak** untuk cepat), lalu amati:
   - Status node (`MENUNGGU ACK…` → `TERKOMIT` untuk sinkron, langsung `TERKOMIT` untuk asinkron)
   - Paket replikasi berjalan di sepanjang garis koneksi
   - Badge `LAG: Xms` pada replica saat mode asinkron
5. **Master–Slave**: coba tombol **Simulasikan Master Down** untuk melihat apakah failover
   aman (sinkron) atau berisiko kehilangan data (asinkron).
6. **Master–Master**: coba tombol **Putuskan Jaringan (Partition)** untuk mensimulasikan
   split-brain — tulis key yang sama di kedua master saat partisi aktif, lalu pulihkan
   jaringan untuk melihat konflik diselesaikan lewat last-write-wins.

## Struktur proyek

```
replication-lab/
├── backend/
│   ├── server.js        # Express + Socket.IO + seluruh logika simulasi
│   └── package.json
└── frontend/
    ├── index.html
    ├── vite.config.js
    ├── src/
    │   ├── main.jsx
    │   ├── App.jsx       # layout, kontrol, koneksi socket
    │   ├── Diagram.jsx   # render node, garis koneksi, animasi paket
    │   └── index.css
    └── package.json
```
