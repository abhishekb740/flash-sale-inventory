// Sustained load test of gate.lua. Requests are sent on a fixed schedule, and latency is measured from
// the scheduled time, so a slow Redis (or a slow load generator) shows up instead of being hidden.
// Usage: node redis-load.js <requests/sec> <seconds> <starting tickets> [max waiting requests per server]
import { Worker, isMainThread, parentPort, workerData as w } from 'node:worker_threads';
import fs from 'node:fs'; import Redis from 'ioredis';
const URL_ = process.env.REDIS ?? 'redis://127.0.0.1:56379', WORKERS = 5, CONNS = 6; // 30 connections = 30 API servers
if (isMainThread) {
  const [rate, secs, tokens, cap = 0] = process.argv.slice(2).map(Number);
  const admin = new Redis(URL_); await admin.flushall(); await admin.set('{1}:tokens', tokens);
  const start = Date.now() + 1500;
  const cpu = async () => { const s = await admin.info('cpu'); return +s.match(/used_cpu_sys:([\d.]+)/)[1] + +s.match(/used_cpu_user:([\d.]+)/)[1]; };
  const c0 = await cpu();
  const res = await Promise.all(Array.from({ length: WORKERS }, (_, id) => new Promise((ok, no) =>
    new Worker(new URL(import.meta.url), { workerData: { id, rate: rate / WORKERS, secs, start, cap } }).on('message', ok).on('error', no))));
  const c1 = await cpu();
  const hist = new Float64Array(res[0].hist.length), out = {}; let sent = 0, done = 0, shed = 0, drain = 0;
  for (const r of res) { r.hist.forEach((v, i) => hist[i] += v); for (const k in r.out) out[k] = (out[k] ?? 0) + r.out[k]; sent += r.sent; done += r.done; shed += r.shed; drain = Math.max(drain, r.drain); }
  const pct = p => { let n = 0; for (let i = 0; i < hist.length; i++) { n += hist[i]; if (n >= done * p) return (i === hist.length - 1 ? '>' : '') + (i / 10).toFixed(1); } };
  console.log(`target ${rate}/s x ${secs}s${cap ? `, cap ${cap}/server` : ''}: sent ${sent}, answered ${done}, refused locally ${shed}, finished ${drain} ms after schedule end`);
  console.log(`   answered ${(done / (secs + Math.max(0, drain) / 1000)) | 0}/s; latency ms p50=${pct(.5)} p99=${pct(.99)} p99.9=${pct(.999)} max=${Math.max(...res.map(r => r.max)).toFixed(1)}; avg Redis CPU ${((c1 - c0) / secs * 100) | 0}% of a core; ${JSON.stringify(out)}; tokens left ${await admin.get('{1}:tokens')}`);
  admin.disconnect();
} else {
  const lua = fs.readFileSync(new URL('gate.lua', import.meta.url), 'utf8');
  const conns = Array.from({ length: CONNS }, () => { const r = new Redis(URL_, { enableAutoPipelining: true }); r.defineCommand('gate', { numberOfKeys: 3, lua }); return r; });
  await Promise.all(conns.map(c => c.gate('{1}:none', '{1}:warm', '{1}:pending', 1, 'x', 'x')));
  const hist = new Array(100001).fill(0), out = {}, waiting = new Array(CONNS).fill(0); let sent = 0, done = 0, shed = 0, max = 0, next = 0;
  const t0 = performance.now() + (w.start - Date.now()), total = w.rate * w.secs;
  const finish = () => { if (next >= total && done === sent) { parentPort.postMessage({ hist, out, sent, done, shed, max, drain: Math.round(performance.now() - t0 - w.secs * 1000) }); conns.forEach(c => c.disconnect()); return true; } };
  (function tick() {
    const due = Math.min(total, Math.floor((performance.now() - t0) / 1000 * w.rate));
    for (; next < due; next++) {
      const n = next, c = n % CONNS, at = t0 + n / w.rate * 1000;
      if (w.cap && waiting[c] >= w.cap) { shed++; continue; }
      sent++; waiting[c]++;
      conns[c].gate('{1}:tokens', `{1}:u:${w.id}:${n}`, '{1}:pending', 1, '00000000-0000-0000-0000-000000000000', `${w.id}:${n}`).then(g => {
        const l = performance.now() - at; done++; waiting[c]--; max = Math.max(max, l); hist[Math.min(100000, Math.round(l * 10))]++; out[g] = (out[g] ?? 0) + 1;
      });
    }
    if (!finish()) setTimeout(tick, 1);
  })();
}
