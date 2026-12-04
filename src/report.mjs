// Human-readable comparison of the scheduling variants.

export function formatTable(runs) {
  const lines = [];
  const pad = (s, n) => String(s).padEnd(n);
  const num = (s, n) => String(s).padStart(n);

  lines.push(
    `${pad('variant', 46)} ${num('files', 5)} ${num('ok', 4)} ${num('sends', 6)} ${num('retries', 7)} ` +
      `${num('ambig', 5)} ${num('repairs', 7)} ${num('ok?', 4)} ${num('wall ms', 8)} ${num('maxAct', 6)} ${num('stall', 5)} ` +
      `${num('waitP50', 8)} ${num('waitP90', 8)} ${num('waitMax', 8)}`,
  );
  lines.push('-'.repeat(148));
  for (const r of runs) {
    const t = r.totals;
    const w = r.windowStats;
    const p = w.pooled;
    lines.push(
      `${pad(shortLabel(r), 46)} ${num(r.uploads, 5)} ${num(r.complete ? 'yes' : 'NO', 4)} ` +
        `${num(t.sendsCompleted, 6)} ${num(t.retries, 7)} ${num(t.ambiguous, 5)} ${num(t.repairs, 7)} ` +
        `${num(r.contiguous ? 'yes' : 'NO', 4)} ${num(t.wallMs.toFixed(1), 8)} ` +
        `${num(w.maxActivePerWindow, 6)} ${num(w.maxStallOverlap, 5)} ` +
        `${num(fmtMs(p.waitP50), 8)} ${num(fmtMs(p.waitP90), 8)} ${num(fmtMs(p.waitMax), 8)}`,
    );
  }
  return lines.join('\n');
}

export function formatDetails(runs) {
  const out = [];
  for (const r of runs) {
    const w = r.windowStats;
    out.push(
      [
        `## ${r.label}  (${r.variant})`,
        `capacity: ${w.windows} window(s) x ${w.limitPerWindow} = ${w.aggregateCapacity} concurrent send(s)`,
        `grants: ${w.grants}  queued grants: ${w.queuedGrants}  (%queued ${pct(w.queuedGrants, w.grants)})`,
        `queued-wait: p50=${fmtMs(w.pooled.waitP50)} p90=${fmtMs(w.pooled.waitP90)} max=${fmtMs(w.pooled.waitMax)} mean=${fmtMs(w.pooled.waitMean)}`,
        `attempts: ${r.totals.attempts}  retries: ${r.totals.retries}  abandoned: ${r.totals.abandoned}  ambiguous: ${r.totals.ambiguous}  repairs: ${r.totals.repairs}`,
        `window occupancy while a send stalled past its deadline: peak ${w.maxStallOverlap} lease(s) held (limit ${w.limitPerWindow})`,
        `complete calls: ${r.totals.completes}  submit calls: ${r.totals.submits}  wall: ${fmtMs(r.totals.wallMs)}`,
        `content: every file digest matches source: ${r.complete ? 'yes' : 'NO'}; contiguous ordinals: ${r.contiguous ? 'yes' : 'NO'}`,
        '',
      ].join('\n'),
    );
  }
  return out.join('\n');
}

function shortLabel(r) {
  const text = `${r.label} [${r.windowStats.windows}w x${r.windowStats.limitPerWindow}]`;
  return text.length > 46 ? `${text.slice(0, 45)}…` : text;
}

function fmtMs(x) {
  if (!x) return '0';
  return `${(x / 1).toFixed(1)}ms`;
}

function pct(a, b) {
  return b ? `${((a / b) * 100).toFixed(1)}%` : '0%';
}

export function formatPlacement(runs, slowName, fmt) {
  const lines = ['business-submit placement (after selection closes):'];
  for (const r of runs) {
    const slow = r.perFile.filter((f) => f.submittedBy === slowName);
    const maxSubmit = Math.max(...r.perFile.map((f) => f.submitLatencyMs ?? 0));
    lines.push(`  ${r.label}: ${slow.length}/${r.uploads} to '${slowName}', slowest submit ${fmt(maxSubmit)}`);
  }
  return lines.join('\n');
}
