import React, { useEffect, useState } from 'react';

function Packet({ p, nodes, onDone }) {
  const from = nodes[p.from];
  const to = nodes[p.to];
  const [pos, setPos] = useState({ x: from.x, y: from.y });

  useEffect(() => {
    const raf = requestAnimationFrame(() => setPos({ x: to.x, y: to.y }));
    const t = setTimeout(() => onDone(p.id), p.duration + 60);
    return () => { cancelAnimationFrame(raf); clearTimeout(t); };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return (
    <div
      className="packet"
      style={{
        left: pos.x + '%',
        top: pos.y + '%',
        background: p.color,
        transition: `left ${p.duration}ms linear, top ${p.duration}ms linear`
      }}
    >
      {p.label}
    </div>
  );
}

function NodeBox({ node, selected, onSelect }) {
  const classes = ['node', node.role];
  if (node.role === 'master') classes.push('selectable');
  if (selected) classes.push('selected');
  if (node.status === 'waiting') classes.push('status-waiting');
  else if (node.status === 'committed') classes.push('status-committed');
  else if (node.status === 'offline') classes.push('status-offline');
  else if (node.status === 'conflict') classes.push('status-conflict');

  let statusText = 'SIAP';
  if (node.status === 'waiting') statusText = 'MENUNGGU ACK…';
  else if (node.status === 'committed') statusText = 'TERKOMIT';
  else if (node.status === 'offline') statusText = 'OFFLINE';
  else if (node.status === 'conflict') statusText = 'KONFLIK!';

  const rows = node.history.slice(-3).reverse();

  return (
    <div
      className={classes.join(' ')}
      style={{ left: node.x + '%', top: node.y + '%' }}
      onClick={() => node.role === 'master' && onSelect(node.id)}
    >
      <div className="node-role">{node.label}</div>
      <div className="node-status">
        {statusText}
        {node.role === 'replica' && node.lag !== null && node.lag !== undefined && (
          <div className="lag-badge">LAG: {node.lag}ms</div>
        )}
      </div>
      <div className="node-data">
        {rows.length === 0 ? (
          <div className="empty">belum ada data</div>
        ) : (
          rows.map((h, i) => (
            <div key={i} className={`row ${i === 0 ? 'latest' : ''}`}>
              <span>{h.key} = {h.value}</span>
              <span style={{ opacity: 0.5 }}>v{h.ts}</span>
            </div>
          ))
        )}
      </div>
    </div>
  );
}

export default function Diagram({ nodes, edges, selected, syncMode, partitioned, packets, onSelect, onPacketDone }) {
  // de-duplicate bidirectional edges for line drawing (master-master has both directions)
  const seen = new Set();
  const lines = [];
  edges.forEach(([from, to]) => {
    const key = [from, to].sort().join('-');
    if (seen.has(key)) return;
    seen.add(key);
    lines.push({ key, from, to });
  });

  return (
    <div className="stage">
      <svg className="lines" viewBox="0 0 100 100" preserveAspectRatio="none">
        {lines.map(l => {
          const a = nodes[l.from], b = nodes[l.to];
          const cls = ['edge-line', syncMode === 'sync' ? 'sync-line' : 'async-line'];
          if (partitioned) cls.push('partitioned');
          return (
            <line
              key={l.key}
              x1={a.x} y1={a.y} x2={b.x} y2={b.y}
              className={cls.join(' ')}
            />
          );
        })}
      </svg>

      {Object.values(nodes).map(n => (
        <NodeBox key={n.id} node={n} selected={selected === n.id} onSelect={onSelect} />
      ))}

      {packets.map(p => (
        <Packet key={p.id} p={p} nodes={nodes} onDone={onPacketDone} />
      ))}
    </div>
  );
}
