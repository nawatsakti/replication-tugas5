import React, { useEffect, useRef, useState, useCallback } from 'react';
import { io } from 'socket.io-client';
import Diagram from './Diagram.jsx';

const BACKEND_URL = import.meta.env.VITE_BACKEND_URL || 'http://localhost:4000';

const CONCEPTS = {
  'master-slave|sync':
    'Sinkron: Master menunggu ACK dari semua replica sebelum bilang "commit" ke client. Latensi tulis lebih tinggi (mengikuti replica terlambat), tapi kalau master mati, tidak ada data yang hilang — semua replica sudah punya salinan.',
  'master-slave|async':
    'Asinkron: Master langsung bilang "commit" ke client, lalu replikasi jalan di belakang layar. Latensi tulis rendah, tapi ada jendela waktu (replication lag) di mana replica masih punya data lama — dan kalau master mati sebelum sempat replikasi, data itu bisa hilang.',
  'master-master|sync':
    'Sinkron pada Master–Master: kedua master saling menunggu ACK sebelum commit, jadi tiap tulisan diserialkan. Menulis di node manapun jadi lebih lambat, tapi risiko konflik nyaris hilang.',
  'master-master|async':
    'Asinkron pada Master–Master: kedua node bisa menerima tulisan sendiri-sendiri dan langsung commit lokal. Ini cepat, tapi kalau key yang sama ditulis di kedua master hampir bersamaan, terjadi konflik yang diselesaikan lewat last-write-wins.'
};

function nowStr(ts) {
  const d = new Date(ts);
  const p = n => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${String(d.getMilliseconds()).padStart(3, '0')}`;
}

export default function App() {
  const socketRef = useRef(null);
  const logBodyRef = useRef(null);

  const [connected, setConnected] = useState(false);
  const [state, setState] = useState(null); // { topology, syncMode, delay, masterDown, partitioned, selected, nodes, edges }
  const [log, setLog] = useState([]);
  const [packets, setPackets] = useState([]);
  const [keyInput, setKeyInput] = useState('user:42');
  const [valueInput, setValueInput] = useState('A1');

  useEffect(() => {
    const socket = io(BACKEND_URL, { transports: ['websocket', 'polling'] });
    socketRef.current = socket;

    socket.on('connect', () => setConnected(true));
    socket.on('disconnect', () => setConnected(false));
    socket.on('state', s => setState(s));
    socket.on('log', entry => {
      setLog(prev => [...prev, entry]);
    });
    socket.on('packet', p => {
      const id = Math.random().toString(36).slice(2);
      setPackets(prev => [...prev, { ...p, id }]);
    });

    return () => socket.disconnect();
  }, []);

  useEffect(() => {
    if (logBodyRef.current) {
      logBodyRef.current.scrollTop = logBodyRef.current.scrollHeight;
    }
  }, [log]);

  const removePacket = useCallback(id => {
    setPackets(prev => prev.filter(p => p.id !== id));
  }, []);

  const emit = (event, payload) => socketRef.current && socketRef.current.emit(event, payload || {});

  if (!state) {
    return (
      <div className="wrap">
        <p className="eyebrow">Simulasi Interaktif</p>
        <h1>Replication <span>Lab</span></h1>
        <p className="lede">Menyambungkan ke backend di {BACKEND_URL}…</p>
      </div>
    );
  }

  const { topology, syncMode, delay, masterDown, partitioned, selected, nodes, edges } = state;
  const conceptKey = `${topology}|${syncMode}`;
  const source = nodes[selected];
  const writeDisabled = !source || source.status === 'offline' || source.status === 'waiting';

  // derive banner content client-side from current node state
  let bannerNode = null;
  if (topology === 'master-slave' && masterDown) {
    const m = nodes.M;
    const behind = ['S1', 'S2'].filter(id => nodes[id].dataTs < m.dataTs);
    if (behind.length > 0) {
      const lines = behind.map(id => {
        const missing = m.history.filter(h => h.ts > nodes[id].dataTs);
        const last = missing[missing.length - 1];
        return `${nodes[id].label} tertinggal — ${last.key}=${last.value} (v${last.ts}) belum direplikasi`;
      });
      bannerNode = (
        <div className="banner danger">
          ⚠️ Risiko kehilangan data bila failover sekarang:<br />
          {lines.map((l, i) => <React.Fragment key={i}>{l}<br /></React.Fragment>)}
        </div>
      );
    } else {
      bannerNode = (
        <div className="banner safe">
          ✅ Semua replica sudah sepenuhnya up-to-date. Failover sekarang aman — nol kehilangan data.
        </div>
      );
    }
  } else if (topology === 'master-master' && partitioned) {
    bannerNode = (
      <div className="banner danger">
        🔌 Partisi aktif — tulisan di M1 dan M2 kini bisa saling menimpa (split-brain) sampai jaringan pulih.
      </div>
    );
  }

  return (
    <div className="wrap">
      <p className="eyebrow">Simulasi Interaktif — Frontend + Backend</p>
      <h1>Replication <span>Lab</span></h1>
      <p className="lede">
        Coba sendiri bagaimana data mengalir antar node database. Semua logika replikasi
        (commit, ACK, lag, konflik) dihitung di backend lewat Socket.IO — frontend ini hanya menampilkannya.
      </p>
      <div className="conn-status">
        <span className={`conn-dot ${connected ? 'on' : ''}`}></span>
        {connected ? `Terhubung ke backend (${BACKEND_URL})` : 'Terputus dari backend…'}
      </div>

      <div className="panel controls">
        <div className="control-group">
          <span className="control-label">Topologi</span>
          <div className="segmented">
            <button
              className={`seg-btn ${topology === 'master-slave' ? 'active' : ''}`}
              onClick={() => emit('action:set-topology', { topology: 'master-slave' })}
            >Master–Slave</button>
            <button
              className={`seg-btn ${topology === 'master-master' ? 'active' : ''}`}
              onClick={() => emit('action:set-topology', { topology: 'master-master' })}
            >Master–Master</button>
          </div>
        </div>
        <div className="control-group">
          <span className="control-label">Mode Replikasi</span>
          <div className="segmented">
            <button
              className={`seg-btn ${syncMode === 'sync' ? 'active' : ''}`}
              onClick={() => emit('action:set-sync', { mode: 'sync' })}
            >Sinkron</button>
            <button
              className={`seg-btn ${syncMode === 'async' ? 'active' : ''}`}
              onClick={() => emit('action:set-sync', { mode: 'async' })}
            >Asinkron</button>
          </div>
        </div>
        <div className="control-group">
          <span className="control-label">Latensi Jaringan — <b>{delay}</b>ms</span>
          <input
            type="range" min="100" max="2500" step="50" value={delay}
            onChange={e => emit('action:set-delay', { delay: parseInt(e.target.value, 10) })}
          />
        </div>
      </div>

      <div className={`panel concept ${syncMode === 'async' ? 'async' : ''}`}>
        <div className="dot"></div>
        <p>{CONCEPTS[conceptKey]}</p>
      </div>

      <div className="main-grid">
        <div className="panel stage-wrap">
          <Diagram
            nodes={nodes}
            edges={edges}
            selected={selected}
            syncMode={syncMode}
            partitioned={partitioned}
            packets={packets}
            onSelect={id => emit('action:select', { nodeId: id })}
            onPacketDone={removePacket}
          />
          {bannerNode}
        </div>

        <div className="panel side-panel">
          <div className="side-title">Tulis Data</div>
          <div className="field">
            <label>Key</label>
            <input value={keyInput} onChange={e => setKeyInput(e.target.value)} />
          </div>
          <div className="field">
            <label>Value</label>
            <input value={valueInput} onChange={e => setValueInput(e.target.value)} />
          </div>
          <div className="target-line">Target tulis: <strong>{source ? source.label : '-'}</strong></div>
          <div className="actions">
            <button
              className="btn primary"
              disabled={writeDisabled}
              onClick={() => emit('action:write', { key: keyInput, value: valueInput })}
            >Tulis Data</button>
            <button
              className="btn ghost"
              onClick={() => {
                const keys = ['user:42', 'order:7', 'cart:9', 'session:x', 'price:sku1'];
                const k = keys[Math.floor(Math.random() * keys.length)];
                const v = Math.random().toString(36).slice(2, 6).toUpperCase();
                setKeyInput(k);
                setValueInput(v);
                emit('action:write', { key: k, value: v });
              }}
            >🎲 Acak</button>
          </div>

          <div className="actions">
            {topology === 'master-slave' ? (
              <button className="btn warn" onClick={() => emit('action:toggle-crash')}>
                {masterDown ? 'Pulihkan Master' : 'Simulasikan Master Down'}
              </button>
            ) : (
              <button className="btn warn" onClick={() => emit('action:toggle-partition')}>
                {partitioned ? 'Pulihkan Jaringan' : 'Putuskan Jaringan (Partition)'}
              </button>
            )}
          </div>

          <div className="legend">
            <div className="legend-item"><span className="legend-swatch" style={{ background: 'var(--master)' }}></span> Master (menerima tulis)</div>
            <div className="legend-item"><span className="legend-swatch" style={{ background: 'var(--replica)' }}></span> Replica / Slave</div>
            <div className="legend-item"><span className="legend-swatch" style={{ background: 'var(--sync)' }}></span> Paket replikasi sinkron</div>
            <div className="legend-item"><span className="legend-swatch" style={{ background: 'var(--async)' }}></span> Paket replikasi asinkron</div>
            <div className="legend-item"><span className="legend-swatch" style={{ background: 'var(--conflict)' }}></span> Konflik / offline</div>
          </div>
        </div>
      </div>

      <div className="panel log-panel">
        <div className="log-header">
          <span>LOG AKTIVITAS</span>
          <button
            className="btn ghost small"
            onClick={() => { setLog([]); emit('action:reset'); }}
          >Reset Simulasi</button>
        </div>
        <div className="log-body" ref={logBodyRef}>
          {log.map((entry, i) => (
            <div key={i} className={`log-line ${entry.type || 'system'}`}>
              <span className="t">{nowStr(entry.time)}</span>
              <span dangerouslySetInnerHTML={{ __html: entry.msg }} />
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
