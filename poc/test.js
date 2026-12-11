// Proof of concept: real Postgres + real Redis. Every scenario ends by auditing the database.
import fs from 'node:fs'; import { randomUUID } from 'node:crypto';
import pg from 'pg'; import Redis from 'ioredis';
const PG = process.env.PG ?? 'postgres://postgres:pw@127.0.0.1:55432/postgres';
const PODS = 30, N = 10_000, USERS = 100_000;
const pool = new pg.Pool({ connectionString: PG, max: PODS }); pool.on('error', () => {});
const admin = new pg.Pool({ connectionString: PG, max: 2, application_name: 'admin' });
const redis = new Redis(process.env.REDIS ?? 'redis://127.0.0.1:56379', { enableAutoPipelining: true });
const keys = u => ['{1}:tokens', `{1}:u:${u}`, '{1}:pending'];
function addScripts(r) { for (const f of ['gate', 'settle', 'release', 'repair']) r.defineCommand(f, { numberOfKeys: 3, lua: fs.readFileSync(new URL(f + '.lua', import.meta.url), 'utf8') }); return r; }
addScripts(redis);
const q = async (s, p) => (await admin.query(s, p)).rows;
const sleep = ms => new Promise(r => setTimeout(r, ms));
let failed = 0;
const check = (ok, what) => { if (!ok) failed++; console.log(`   ${ok ? 'PASS' : 'FAIL'}  ${what}`); };

async function reset(tokens = N) {
  await redis.flushall(); await redis.set('{1}:tokens', tokens);
  await q('TRUNCATE tickets, orders, sales, hot_counter CASCADE');
  await q("INSERT INTO sales VALUES (1,'ON_SALE')");
  await q('INSERT INTO tickets SELECT 1, g FROM generate_series(1,$1::int) g', [N]);
  await q('INSERT INTO hot_counter VALUES (1,$1)', [N]);
  await q('VACUUM ANALYZE tickets');
}
// One batch in flight per pod. Claims that arrive during a commit form the next batch.
class Pod {
  queue = []; busy = false; stats = { batches: 0, retries: 0 };
  claim(user, qty, id = randomUUID()) { return new Promise(done => { this.queue.push({ id, user, qty, done }); this.pump(); }); }
  async pump() {
    if (this.busy) return; this.busy = true;
    while (this.queue.length) {
      const b = this.queue.splice(0, 100);
      for (;;) try { // same order ids on every retry, so a lost COMMIT reply is harmless
        const { rows } = await pool.query('SELECT * FROM claim_batch(1,$1,$2,$3)', [b.map(x => x.id), b.map(x => x.user), b.map(x => x.qty)]);
        this.stats.batches++;
        const by = new Map(rows.map(r => [r.user_id, r]));
        b.forEach(x => x.done(by.get(String(x.user)))); break;
      } catch (e) { if (e.code && /^(22|23|42|P0)/.test(e.code)) throw e; this.stats.retries++; await sleep(20 + Math.random() * 50); }
    }
    this.busy = false;
  }
}
// What an API server does for one request.
async function buy(pod, user, qty, on = {}) {
  let id = randomUUID();
  const g = await redis.gate(...keys(user), qty, id, user), [word, savedQty, savedId] = g.split(':');
  on.gate?.();
  if (word === 'PENDING') { qty = +savedQty; id = savedId; }           // resume with the original order
  else if (word !== 'GRANTED') return { gate: word };
  const r = await pod.claim(user, qty, id);
  on.saved?.(r);                                                        // the buyer is told now; Redis is updated after
  await redis.settle(...keys(user), user, id, r.order_id ?? '');
  return { gate: word, ...r };
}
// Runs every second. Returns permits nobody used within 10 s, then repairs the counter if no permit is reserved.
async function worker() {
  let released = 0;
  const [sec, us] = await redis.time();                                 // Redis's clock, never this server's
  const late = await redis.zrangebyscore('{1}:pending', '-inf', sec * 1000 + Math.floor(us / 1000), 'LIMIT', 0, 500);
  if (late.length) {
    const seen = await Promise.all(late.map(u => redis.get(`{1}:u:${u}`)));
    const orders = new Map((await q("SELECT user_id, id FROM orders WHERE sale_id=1 AND status IN ('HELD','PAID') AND user_id = ANY($1)", [late])).map(o => [o.user_id, o.id]));
    await Promise.all(late.map(async (u, i) => {
      if (orders.has(u)) await redis.settle(...keys(u), u, '', orders.get(u));
      else if (seen[i]?.startsWith('PENDING')) { const n = await redis.release(...keys(u), u, seen[i]); released += n; }   // not `x += await`: overlapping calls lose counts
    }));
  }
  if (await redis.zcard('{1}:pending') === 0) {
    const [{ n }] = await q('SELECT count(*)::int n FROM tickets WHERE sale_id=1 AND order_id IS NULL');
    await redis.repair(...keys('-'), n);
  }
  return released;
}
// Freezes Redis so the request really times out after 250 ms, yet still runs when Redis wakes up.
async function loseReply(user, qty) {
  const r = addScripts(new Redis(process.env.REDIS ?? 'redis://127.0.0.1:56379')); await r.ping();
  await redis.call('CLIENT', 'PAUSE', 500, 'ALL');
  const call = r.gate(...keys(user), qty, randomUUID(), user).catch(() => {});
  const timedOut = await Promise.race([call.then(() => false), sleep(250).then(() => true)]);
  await call; r.disconnect(); return timedOut;
}
async function sale({ qty = () => 1, dupes = 0, during, waves } = {}) {
  const pods = Array.from({ length: PODS }, () => new Pod());
  const reqs = []; for (let u = 1; u <= USERS; u++) { reqs.push(u); if (Math.random() < dupes) reqs.push(u); }
  for (let i = reqs.length - 1; i > 0; i--) { const j = Math.random() * (i + 1) | 0; [reqs[i], reqs[j]] = [reqs[j], reqs[i]]; }
  const wants = new Map(); const want = u => wants.get(u) ?? (wants.set(u, qty()), wants.get(u));
  const t0 = performance.now(), won = [], gate = {}; let lastWin = 0, lastGate = 0, running = true;
  const extra = during?.(() => running);
  await Promise.all(reqs.map(async (u, i) => {
    if (waves) await sleep(Math.floor(i / 5000) * 100);                 // 5,000 people every 100 ms
    const r = await buy(pods[i % PODS], u, want(u), {
      gate: () => { lastGate = performance.now() - t0; },
      saved: x => { if (x.outcome === 'CLAIMED') { lastWin = performance.now() - t0; won.push(lastWin); } } });
    gate[r.gate] = (gate[r.gate] ?? 0) + 1;
  }));
  const total = performance.now() - t0; running = false; await extra;
  won.sort((a, b) => a - b);
  const batches = pods.reduce((s, p) => s + p.stats.batches, 0), retries = pods.reduce((s, p) => s + p.stats.retries, 0);
  console.log(`   ${reqs.length} requests; last Redis answer at ${lastGate | 0} ms; last ticket committed at ${lastWin | 0} ms; ${batches} DB transactions; ${retries} retries; gate=${JSON.stringify(gate)}`);
  return { won, lastWin };
}
async function audit() {
  const [a] = await q(`SELECT (SELECT count(*)::int FROM tickets) total,
    (SELECT count(*)::int FROM tickets WHERE order_id IS NOT NULL) sold,
    (SELECT coalesce(sum(qty),0)::int FROM orders WHERE status IN ('HELD','PAID')) promised,
    (SELECT count(*)::int FROM orders o WHERE status IN ('HELD','PAID') AND qty <> (SELECT count(*) FROM tickets t WHERE t.order_id=o.id)) short,
    (SELECT count(*)::int FROM tickets t JOIN orders o ON o.id=t.order_id WHERE o.status NOT IN ('HELD','PAID')) orphaned`);
  check(a.total === N && a.sold <= N && a.sold === a.promised && !a.short && !a.orphaned, `no oversell: ${a.sold} tickets owned, ${a.promised} promised to buyers, ${a.short} short orders, ${a.orphaned} orphans`);
  return a;
}
async function flood(sql, label) { // baseline: 10,000 buyers, one transaction each, 60 connections
  await reset(); const p = new pg.Pool({ connectionString: PG, max: 60 }); const t0 = performance.now();
  await Promise.all(Array.from({ length: N }, () => p.query(sql))); console.log(`   ${label}: ${performance.now() - t0 | 0} ms`); await p.end();
}

await admin.query(fs.readFileSync(new URL('schema.sql', import.meta.url), 'utf8'));
await Promise.all(Array.from({ length: PODS }, () => pool.query('SELECT pg_sleep(0.2)')));

console.log('\n0. Baselines (10,000 sales, one transaction per sale, no losing traffic)');
await flood('UPDATE hot_counter SET remaining = remaining - 1 WHERE id = 1 AND remaining > 0', 'hot counter row');

console.log('\n1. Normal sale: 100k buyers in waves of 5,000 every 100 ms, 10% double-click');
for (let i = 0; i < 3; i++) { await reset(); const r = await sale({ dupes: .1, waves: true }); const a = await audit(); check(a.sold === N, 'sold every ticket'); check(r.lastWin < 3000, `under 3 s (${r.lastWin | 0} ms)`); }

console.log('\n1b. Same crowd with no waves: every request in the same instant (time reported, not checked)');
for (let i = 0; i < 3; i++) { await reset(); await sale({ dupes: .1 }); check((await audit()).sold === N, 'sold every ticket'); }

console.log('\n2. Mixed quantities 1-4');
await reset(); await sale({ qty: () => 1 + (Math.random() * 4 | 0) }); { const a = await audit(); check(N - a.sold <= 3, `${N - a.sold} tickets left over`); }

console.log('\n3. Redis lies: it hands out 25,000 permits for 10,000 tickets');
await reset(25_000); await sale(); { const a = await audit(); check(a.sold === N, 'sold exactly 10,000'); }

console.log('\n4. Chaos: database connections killed every 30 ms during the sale');
await reset(); let kills = 0;
await sale({ during: async on => { while (on()) { const r = await q("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%claim_batch%' AND pid <> pg_backend_pid() ORDER BY random() LIMIT 5"); kills += r.length; await sleep(30); } } });
console.log(`   killed ${kills} connections`); { const a = await audit(); check(a.sold === N, 'sold every ticket'); }

console.log('\n5. Payment and expiry fire at the same moment on every order');
await q("UPDATE orders SET hold_expires_at = now() - interval '1 second'");
{ const ids = (await q('SELECT id FROM orders')).map(r => r.id); let paid = 0, expired = 0, both = 0;
  await Promise.all(ids.map(async id => {
    const pay = () => pool.query('SELECT mark_paid($1) v', [id]), exp = () => pool.query('SELECT expire_hold($1) v', [id]);
    const [x, y] = Math.random() < .5 ? await Promise.all([pay(), exp()]) : (await Promise.all([exp(), pay()])).reverse();
    paid += x.rows[0].v; expired += y.rows[0].v; both += x.rows[0].v === y.rows[0].v; }));
  console.log(`   ${paid} paid, ${expired} expired`); check(both === 0, 'exactly one side won every race'); await audit(); }

console.log('\n6. Same user hits 30 pods at once, bypassing the Redis check');
await reset(); { const r = await Promise.all(Array.from({ length: 30 }, () => new Pod().claim(7, 4)));
  check(r.filter(x => x.outcome === 'CLAIMED').length === 1, `1 order created; ${r.filter(x => x.outcome === 'ALREADY_HAVE').length} got the same order back`); await audit(); }

console.log('\n7. Attacker sends quantity -5');
await reset(); check(await redis.gate(...keys(1), -5, 'x', 1) === 'BAD_QTY' && await redis.get('{1}:tokens') === String(N), 'rejected, stock unchanged');

console.log('\n8. Redis loses all its data');
await reset(); await redis.flushall(); check(await redis.gate(...keys(1), 1, 'x', 1) === 'PAUSED', 'gate fails closed');
await worker(); check(await redis.get('{1}:tokens') === String(N), 'worker rebuilds the counter from Postgres');

const RAHUL = 999_999, PRIYA = 999_998, pod = new Pod(), left = () => redis.get('{1}:tokens').then(Number);
console.log('\n9. Redis gives Rahul a permit but the reply is lost. Everyone else then buys. Rahul retries.');
await reset(); check(await loseReply(RAHUL, 1), 'the request timed out');
check((await redis.get(`{1}:u:${RAHUL}`))?.startsWith('PENDING:1:'), 'but Redis did take his ticket'); await sale();
check(await worker() === 0 && await left() === 0, 'worker keeps his ticket reserved inside 10 s');
{ const r = await buy(pod, RAHUL, 4); check(r.gate === 'PENDING' && r.outcome === 'CLAIMED', 'his retry gets the ticket immediately');
  check((await q('SELECT qty FROM orders WHERE user_id=$1', [RAHUL]))[0].qty === 1, 'he asked for 4 on the retry but still gets his original 1');
  check((await audit()).sold === N, 'sold every ticket'); }

console.log('\n10. Same, but Rahul never retries');
await reset(); await loseReply(RAHUL, 1); await sale();
check((await buy(pod, PRIYA, 1)).gate === 'SOLD_OUT', 'Priya is refused while his ticket is reserved');
await sleep(10_500); { const [a, b] = await Promise.all([worker(), worker()]); check(a + b === 1 && await left() === 1, 'after 10 s the ticket is back on sale once, even with two workers running'); }
check((await buy(pod, PRIYA, 1)).outcome === 'CLAIMED', 'Priya gets it');
check((await buy(pod, RAHUL, 1)).gate === 'SOLD_OUT', 'Rahul is too late'); check((await audit()).sold === N, 'sold every ticket');

console.log('\n11. Server crashes after Postgres saved the order but before telling Redis');
await reset(); { const id = randomUUID(); await redis.gate(...keys(RAHUL), 1, id, RAHUL); await pod.claim(RAHUL, 1, id); }
await sleep(10_500); check(await worker() === 0 && await left() === N - 1, 'worker finds his order and does not resell the ticket');
check((await redis.get(`{1}:u:${RAHUL}`)).startsWith('WON:'), 'Redis now knows he won'); await audit();

console.log('\n12. 2,000 late retries race two workers returning their permits');
await reset(); await Promise.all(Array.from({ length: 2000 }, (_, i) => redis.gate(...keys(500_000 + i), 1, randomUUID(), 500_000 + i)));
await sleep(10_500); { let back = 0; const pods = Array.from({ length: PODS }, () => new Pod());
  await Promise.all([...Array.from({ length: 2000 }, (_, i) => sleep(Math.random() * 600).then(() => buy(pods[i % PODS], 500_000 + i, 1))),
    ...[1, 2].map(async () => { for (let i = 0; i < 10; i++) { const n = await worker(); back += n; await sleep(5); } })]);
  console.log(`   ${back} permits were returned during the race`); check(back > 0 && back < 2000, 'the race really happened'); await sale(); for (let i = 0; i < 2; i++) await worker(); await sale(); check((await audit()).sold === N, 'still exactly 10,000 sold'); }

const owned = async u => (await q("SELECT count(*)::int n FROM tickets t JOIN orders o ON o.id=t.order_id WHERE o.user_id=$1", [u]))[0].n;
console.log('\n13. Rahul owns 4 tickets and keeps clicking Buy, more than 10 s later');
await reset(); check((await buy(pod, RAHUL, 4)).outcome === 'CLAIMED' && (await redis.get(`{1}:u:${RAHUL}`)).startsWith('WON:'), 'he buys 4 and his mark becomes WON');
await sleep(10_500); await worker(); check(await left() === N - 4 && (await redis.get(`{1}:u:${RAHUL}`)).startsWith('WON:'), 'still WON after 10 s');
{ const r = await Promise.all(Array.from({ length: 50 }, () => buy(pod, RAHUL, 4))); check(r.every(x => x.gate === 'WON') && await left() === N - 4, '50 more clicks: Redis takes nothing'); }
await redis.del(`{1}:u:${RAHUL}`);
{ const r = await buy(pod, RAHUL, 4); check(r.gate === 'GRANTED' && r.outcome === 'ALREADY_HAVE', 'Redis forgets him and grants 4 more: Postgres refuses'); }
check(await left() === N - 4 && (await redis.get(`{1}:u:${RAHUL}`)).startsWith('WON:'), 'the 4 permits go back and his mark is WON again');
check(await owned(RAHUL) === 4, 'he owns exactly 4');

console.log('\n14. Trying to get more than 4 tickets');
await reset(); check((await buy(pod, RAHUL, 5)).gate === 'BAD_QTY', 'asking for 5 is refused by Redis');
{ const e = await q('SELECT * FROM claim_batch(1,$1,$2,$3)', [[randomUUID()], [RAHUL], [5]]).catch(x => x); check(e.code === '23514', 'asking for 5 is refused by Postgres even without Redis'); }
await Promise.all(Array.from({ length: 100 }, (_, i) => new Pod().claim(RAHUL, 1 + i % 4)));
{ const n = await owned(RAHUL), o = (await q('SELECT count(*)::int n FROM orders WHERE user_id=$1', [RAHUL]))[0].n; check(o === 1 && n >= 1 && n <= 4, `100 simultaneous orders with no Redis check: ${o} order, ${n} ticket(s)`); } await audit();

console.log(failed ? `\n${failed} CHECKS FAILED` : '\nALL CHECKS PASSED');
await pool.end(); await admin.end(); redis.disconnect(); process.exit(failed ? 1 : 0);
