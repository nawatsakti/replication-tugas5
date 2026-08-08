/**
 * Replication Lab — Backend
 * Menyimpan seluruh state & logika simulasi replikasi database
 * (master-slave / master-master, sinkron / asinkron, crash & network partition).
 * Frontend hanya bertugas menampilkan & mengirim aksi lewat Socket.IO.
 */

const express = require('express');
const http = require('http');
const cors = require('cors');
const { Server } = require('socket.io');

const app = express();
app.use(cors());
app.get('/', (req, res) => res.send('Replication Lab backend is running.'));

const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

// ---------- Topology definitions ----------
const LAYOUTS = {
  'master-slave': {
    nodes: {
      M:  { role: 'master',  label: 'MASTER',      x: 50, y: 20 },
      S1: { role: 'replica', label: 'REPLICA S1',  x: 22, y: 80 },
      S2: { role: 'replica', label: 'REPLICA S2',  x: 78, y: 80 }
    },
    edges: [['M', 'S1'], ['M', 'S2']]
  },
  'master-master': {
    nodes: {
      M1: { role: 'master', label: 'MASTER 1', x: 28, y: 50 },
      M2: { role: 'master', label: 'MASTER 2', x: 72, y: 50 }
    },
    edges: [['M1', 'M2'], ['M2', 'M1']]
  }
};

function jitter(base) {
  return Math.round(base * (0.7 + Math.random() * 0.6));
}

function esc(s) {
  return String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}

// ---------- Simulation engine (one instance per connected client) ----------
class Simulation {
  constructor(socket) {
    this.socket = socket;
    this.version = 0;
    this.syncMode = 'sync';
    this.delay = 800;
    this.buildTopology('master-slave');
  }

  log(msg, type = 'system') {
    this.socket.emit('log', { msg, type, time: Date.now() });
  }

  emitState() {
    this.socket.emit('state', {
      topology: this.topology,
      syncMode: this.syncMode,
      delay: this.delay,
      masterDown: this.masterDown,
      partitioned: this.partitioned,
      selected: this.selected,
      nodes: this.nodes,
      edges: this.edges
    });
  }

  packet(from, to, label, duration, color) {
    this.socket.emit('packet', { from, to, label, duration, color });
  }

  buildTopology(topo) {
    this.topology = topo;
    this.masterDown = false;
    this.partitioned = false;
    this.partitionQueue = [];
    this.inflightByKey = {};

    const layout = LAYOUTS[topo];
    this.nodes = {};
    Object.keys(layout.nodes).forEach(id => {
      const n = layout.nodes[id];
      this.nodes[id] = {
        id, role: n.role, label: n.label, x: n.x, y: n.y,
        status: 'idle', lag: null, history: [], dataTs: 0
      };
    });
    this.edges = layout.edges;
    this.selected = topo === 'master-slave' ? 'M' : 'M1';
  }

  edgesFrom(id) {
    return this.edges.filter(e => e[0] === id).map(e => e[1]);
  }

  setTopology(topo) {
    if (!LAYOUTS[topo]) return;
    this.buildTopology(topo);
    this.log(`Topologi diubah ke <b>${topo}</b>.`, 'system');
    this.emitState();
  }

  setSync(mode) {
    if (mode !== 'sync' && mode !== 'async') return;
    this.syncMode = mode;
    this.log(`Mode replikasi diubah ke <b>${mode === 'sync' ? 'Sinkron' : 'Asinkron'}</b>.`, 'system');
    this.emitState();
  }

  setDelay(delay) {
    this.delay = Math.max(50, Math.min(5000, Number(delay) || 800));
    this.emitState();
  }

  select(nodeId) {
    if (this.nodes[nodeId] && this.nodes[nodeId].role === 'master') {
      this.selected = nodeId;
      this.emitState();
    }
  }

  write(key, value) {
    key = (key || 'key').toString().trim() || 'key';
    value = (value || 'val').toString().trim() || 'val';
    const source = this.nodes[this.selected];
    if (!source) return;
    if (source.status === 'offline') { this.log('Tidak bisa menulis: master sedang OFFLINE.', 'system'); return; }
    if (source.status === 'waiting') { this.log('Tulisan sebelumnya masih menunggu ACK — tunggu dulu.', 'system'); return; }

    const ts = ++this.version;
    let conflict = false;

    if (this.topology === 'master-master') {
      const inflight = this.inflightByKey[key];
      if (inflight && inflight.sourceId !== this.selected && !inflight.applied) conflict = true;
      this.inflightByKey[key] = { sourceId: this.selected, value, ts, applied: false };
    }

    source.history.push({ key, value, ts });
    source.dataTs = ts;
    this.log(`WRITE key=<b>${esc(key)}</b> value=<b>${esc(value)}</b> → ${source.label}`, 'write');
    this.emitState();

    if (conflict) this.resolveConflict(key, value, ts, this.selected);

    if (this.topology === 'master-master' && this.partitioned) {
      this.partitionQueue.push({ key, value, ts, sourceId: this.selected });
      this.log('⏸ Replikasi ditunda — jaringan sedang terputus. Tulisan di-antrekan.', 'system');
      source.status = 'committed';
      this.emitState();
      setTimeout(() => { if (source.status === 'committed') { source.status = 'idle'; this.emitState(); } }, 900);
      return;
    }

    const targets = this.edgesFrom(this.selected);

    if (this.syncMode === 'sync') {
      source.status = 'waiting';
      this.emitState();

      if (targets.length === 0) {
        source.status = 'committed';
        this.emitState();
        setTimeout(() => { source.status = 'idle'; this.emitState(); }, 1200);
        return;
      }

      let remaining = targets.length;
      targets.forEach(t => {
        const latency = jitter(this.delay);
        this.packet(this.selected, t, `${key}=${value}`, latency, 'var(--sync)');
        setTimeout(() => {
          this.applyToNode(t, key, value, ts);
          if (this.topology === 'master-master' && this.inflightByKey[key] && this.inflightByKey[key].ts === ts) {
            this.inflightByKey[key].applied = true;
          }
          this.log(`ACK diterima dari ${this.nodes[t].label} (Δ${latency}ms)`, 'ack');
          remaining--;
          this.emitState();
          if (remaining === 0) {
            source.status = 'committed';
            this.emitState();
            this.log('COMMIT dikonfirmasi ke client — semua replica sudah menerima (sinkron)', 'commit');
            setTimeout(() => { source.status = 'idle'; this.emitState(); }, 1400);
          }
        }, latency);
      });
    } else {
      source.status = 'committed';
      this.emitState();
      this.log('COMMIT dikonfirmasi ke client seketika (asinkron) — replikasi jalan di belakang layar', 'commit');
      setTimeout(() => { source.status = 'idle'; this.emitState(); }, 1200);

      targets.forEach(t => {
        const latency = jitter(this.delay);
        this.nodes[t].lag = latency;
        this.emitState();
        this.packet(this.selected, t, `${key}=${value}`, latency, 'var(--async)');
        setTimeout(() => {
          this.applyToNode(t, key, value, ts);
          if (this.topology === 'master-master' && this.inflightByKey[key] && this.inflightByKey[key].ts === ts) {
            this.inflightByKey[key].applied = true;
          }
          this.log(`${this.nodes[t].label} menerapkan tulisan (lag ${latency}ms)`, 'apply');
          this.emitState();
        }, latency);
      });
    }
  }

  applyToNode(id, key, value, ts) {
    const n = this.nodes[id];
    n.history.push({ key, value, ts });
    n.dataTs = Math.max(n.dataTs, ts);
    if (n.role === 'replica') n.lag = 0;
  }

  resolveConflict(key, incomingValue, incomingTs, incomingSourceId) {
    const otherId = Object.keys(this.nodes).find(id => id !== incomingSourceId);
    this.log(`⚠ KONFLIK pada key=<b>${esc(key)}</b> — ditulis hampir bersamaan di ${this.nodes[incomingSourceId].label} dan ${this.nodes[otherId].label}`, 'conflict');
    this.nodes[incomingSourceId].status = 'conflict';
    this.nodes[otherId].status = 'conflict';
    this.emitState();
    setTimeout(() => {
      this.nodes[incomingSourceId].status = 'idle';
      this.nodes[otherId].status = 'idle';
      this.emitState();
    }, 1600);

    const otherHistory = this.nodes[otherId].history.filter(h => h.key === key);
    const otherLatest = otherHistory[otherHistory.length - 1];
    let winnerValue = incomingValue, winnerTs = incomingTs;
    if (otherLatest && otherLatest.ts > incomingTs) {
      winnerValue = otherLatest.value; winnerTs = otherLatest.ts;
    }
    this.log(`↳ Diselesaikan via last-write-wins: key=<b>${esc(key)}</b> → <b>${esc(winnerValue)}</b> (v${winnerTs}) menang`, 'conflict');

    setTimeout(() => {
      [incomingSourceId, otherId].forEach(id => {
        this.nodes[id].history.push({ key, value: winnerValue, ts: winnerTs });
        this.nodes[id].dataTs = Math.max(this.nodes[id].dataTs, winnerTs);
      });
      this.emitState();
    }, 500);
  }

  toggleCrash() {
    if (this.topology !== 'master-slave') return;
    this.masterDown = !this.masterDown;
    const m = this.nodes.M;

    if (this.masterDown) {
      m.status = 'offline';
      this.log('🔴 MASTER DOWN — simulasi kegagalan master.', 'system');

      const behind = ['S1', 'S2'].filter(id => this.nodes[id].dataTs < m.dataTs);
      if (behind.length > 0) {
        behind.forEach(id => {
          const missing = m.history.filter(h => h.ts > this.nodes[id].dataTs);
          const last = missing[missing.length - 1];
          this.log(`⚠️ ${this.nodes[id].label} tertinggal — ${esc(last.key)}=${esc(last.value)} (v${last.ts}) belum direplikasi`, 'conflict');
        });
        this.log('⚠️ Failover sekarang akan KEHILANGAN tulisan yang belum sempat direplikasi (efek mode asinkron).', 'conflict');
      } else {
        this.log('✅ Semua replica up-to-date — failover aman, tidak ada data hilang.', 'ack');
      }
    } else {
      m.status = 'idle';
      this.log('🟢 Master dipulihkan kembali online.', 'system');
    }
    this.emitState();
  }

  togglePartition() {
    if (this.topology !== 'master-master') return;
    this.partitioned = !this.partitioned;

    if (this.partitioned) {
      this.log('🔌 Jaringan antar master TERPUTUS (network partition). Kedua master tetap menerima tulisan lokal, tapi tidak bisa saling replikasi.', 'system');
    } else {
      this.log('🔗 Jaringan pulih — memproses antrean replikasi yang tertunda…', 'system');
      this.flushPartitionQueue();
    }
    this.emitState();
  }

  flushPartitionQueue() {
    const queue = this.partitionQueue.slice();
    this.partitionQueue = [];
    if (queue.length === 0) {
      this.log('Tidak ada tulisan tertunda selama partisi.', 'system');
      return;
    }
    const byKey = {};
    queue.forEach(w => { (byKey[w.key] = byKey[w.key] || []).push(w); });

    Object.keys(byKey).forEach(key => {
      const writes = byKey[key];
      const sources = new Set(writes.map(w => w.sourceId));
      const latency = jitter(this.delay);

      if (sources.size > 1) {
        const winner = writes.reduce((a, b) => (b.ts > a.ts ? b : a));
        const losers = [...sources].filter(s => s !== winner.sourceId);
        this.log(`⚠ KONFLIK saat sinkronisasi ulang: key=<b>${esc(key)}</b> ditulis di kedua master selama partisi.`, 'conflict');
        this.log(`↳ Diselesaikan via last-write-wins: <b>${esc(winner.value)}</b> (v${winner.ts}) dari ${this.nodes[winner.sourceId].label} menang.`, 'conflict');

        losers.forEach(sId => {
          this.nodes[sId].status = 'conflict';
          this.emitState();
          this.packet(winner.sourceId, sId, `${key}=${winner.value}`, latency, 'var(--conflict)');
          setTimeout(() => {
            this.nodes[sId].history.push({ key, value: winner.value, ts: winner.ts });
            this.nodes[sId].dataTs = Math.max(this.nodes[sId].dataTs, winner.ts);
            this.nodes[sId].status = 'idle';
            this.emitState();
          }, latency);
        });
      } else {
        const w = writes[writes.length - 1];
        const otherId = Object.keys(this.nodes).find(id => id !== w.sourceId);
        this.packet(w.sourceId, otherId, `${key}=${w.value}`, latency, 'var(--async)');
        setTimeout(() => {
          this.applyToNode(otherId, key, w.value, w.ts);
          this.log(`${this.nodes[otherId].label} menerapkan tulisan tertunda key=${esc(key)} (dari ${this.nodes[w.sourceId].label})`, 'apply');
          this.emitState();
        }, latency);
      }
    });
  }

  reset() {
    this.buildTopology(this.topology);
    this.log('Simulasi direset.', 'system');
    this.emitState();
  }
}

// ---------- Socket.IO wiring ----------
io.on('connection', socket => {
  const sim = new Simulation(socket);
  sim.emitState();
  sim.log('Terhubung ke backend. Pilih topologi & mode replikasi, lalu tulis data.', 'system');

  socket.on('action:set-topology', ({ topology }) => sim.setTopology(topology));
  socket.on('action:set-sync', ({ mode }) => sim.setSync(mode));
  socket.on('action:set-delay', ({ delay }) => sim.setDelay(delay));
  socket.on('action:select', ({ nodeId }) => sim.select(nodeId));
  socket.on('action:write', ({ key, value }) => sim.write(key, value));
  socket.on('action:toggle-crash', () => sim.toggleCrash());
  socket.on('action:toggle-partition', () => sim.togglePartition());
  socket.on('action:reset', () => sim.reset());

  socket.on('disconnect', () => { /* simulation instance is garbage collected */ });
});

const PORT = process.env.PORT || 4000;
server.listen(PORT, () => console.log(`Replication Lab backend jalan di http://localhost:${PORT}`));
