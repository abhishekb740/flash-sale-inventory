# Flash-Sale Inventory: 10,000 tickets in 3 seconds

**Goal:** sell 10,000 concert tickets in 3 seconds, never sell one twice, and never lock the whole database on a request.

## 1. The design in one minute

> **Redis decides who gets in quickly. Postgres decides who owns a ticket.**

1. **Before the sale**, buyers log in, pass bot checks, and receive a signed entry pass. None of that work is left for the 3 seconds.
2. **A Redis counter turns away the losers.** It starts at 10,000. Each request atomically takes tickets from it or gets "sold out" without touching the database.
3. **Postgres records the winners in batches.** It holds exactly 10,000 ticket rows, each with room for one owner. One short transaction claims up to 100 orders and locks only the rows it is claiming.
4. **The buyer sees "it's yours" only after Postgres commits.** They then have 5 minutes to pay.

If Redis crashes, loses data, or hands out too many permits, Postgres still can't oversell, because there is no 10,001st row. Redis errors can slow the sale down, but they can't make it wrong.

**I tested this on real Postgres and Redis.** On one laptop, 100,000 buyers competed for 10,000 tickets. All of them sold in **1.3–2.9 seconds in 20 of 24 runs, with no overselling in any**. The other four took 3.3–4.4 seconds; the laptop's speed varied a lot between runs. **Batching gives the speed; ticket rows give the safety**, because each ticket can have only one owner. See [section 9](#9-proof).

## 2. What "sold in 3 seconds" means

Banks often take several seconds to approve a payment, so 10,000 payments can't be promised in 3 seconds. Here, **sold means a specific buyer exclusively owns the ticket, saved permanently in the database**. Payment follows within 5 minutes.

| Assumption | Value |
|---|---|
| Ticket type | General admission, one price. [Section 10](#10-what-i-left-out) covers reserved seats. |
| Limit | 4 per account, all or nothing |
| Demand | Up to 1 million people for 10,000 tickets, so at least 99% must be told no |
| Worst-case success rate | 10,000 single-ticket orders in 3 s = 3,334 per second |

There are two separate problems: **recording 10,000 wins correctly** and **rejecting about a million requests cheaply**. Postgres handles the first, and everything in front of it handles the second.

## 3. Architecture

```mermaid
flowchart LR
    B["Buyers<br/>up to 1M"] --> E["CDN edge<br/>checks entry pass"]
    E -->|"max 50k/s"| A["API pods x30"]
    A -->|"1. ask for a permit"| R[("Redis<br/>counter")]
    A -->|"2. claim in batches<br/>30 connections"| P[("Postgres<br/>10,000 ticket rows")]
    P -->|"3. committed"| A
    P --> W["Workers<br/>payments, expiry, permits"]
    W --> S["Payment provider"]
    W -.->|"returns unused permits"| R
```

| Layer | Job | If it fails |
|---|---|---|
| Edge | Reject anyone without a valid pass; serve "sold out" | Sale pauses; stock is safe |
| API pods | Ask Redis, batch the winners, reply | Buyer retries on another pod and gets the same order |
| Redis | Reject quickly | Sale pauses for seconds; the counter is rebuilt from Postgres |
| Postgres | Own the truth | Standby takes over with every confirmed order intact |
| Workers | Payments, expired holds, unused permits | Work waits in Postgres and resumes |

### The path of one request

```mermaid
sequenceDiagram
    participant B as Buyer
    participant A as API pod
    participant R as Redis
    participant P as Postgres
    B->>A: POST /claim (pass, qty 2)
    A->>R: gate.lua: take 2?
    alt no tickets left
        R-->>A: SOLD_OUT
        A-->>B: Sold out, join the waitlist?
    else permit granted
        R-->>A: GRANTED
        A->>P: claim_batch (this order + others waiting)
        P-->>A: committed
        A-->>B: They're yours, pay within 5 min
    end
```

## 4. How each part works

### Fair entry, so speed and bots don't win

With plain first-come-first-served, the best bot wins, and a million clicks land in the same instant. Instead:

- The lobby opens 30 minutes early. Buyers log in with a verified phone number, pass a bot check, and get **one entry pass per account**.
- 60 seconds before the sale, everyone in the lobby is assigned a **random wave**: `HMAC(secret, user_id) mod wave_count`. Later arrivals go to the last wave.
- Waves hold 5,000 people and open every 100 ms. This caps load at **50,000 requests per second**, whatever the crowd size.
- The edge enforces the wave time. An early request is told how many milliseconds to wait, so a wrong clock on a phone doesn't matter.
- We publish a hash of the secret before the sale and the secret afterwards, so anyone can verify that the draw was fair.

### The Redis gate

[`gate.lua`](poc/gate.lua), a short Redis script, runs as one atomic step:

1. Does this user already have a claim? `WON` returns their order. `PENDING` means they already hold a permit, so the pod **goes straight to Postgres to finish** with the original quantity and order ID.
2. Is the counter missing? Return `PAUSED`. Missing data must never look like "sold out" or "unlimited".
3. Are there enough tickets? Subtract, **reserve the permit for 10 seconds**, and return `GRANTED`. Otherwise return `SOLD_OUT`, or "only 2 left".

Once stock is gone, pods remember it for 1 second at a time, so most requests never reach Redis. They keep checking because a permit may come back. "Sold out" becomes final only when Postgres has no free tickets left for general sale.

### When a reply gets lost

Rahul asks for a ticket. Redis gives him a permit, but the reply is lost and he sees "try again".

```mermaid
flowchart TD
    A["Redis grants Rahul's permit<br/>but the reply is lost"] --> B{"Does he retry<br/>within 10 seconds?"}
    B -->|"Yes"| C["Redis says PENDING:<br/>he already has a permit"]
    C --> D["Claim in Postgres<br/>It's his"]
    B -->|"No"| E{"Does Postgres already<br/>have his order?"}
    E -->|"Yes"| D
    E -->|"No"| F["Permit returns to Redis<br/>Ticket is back on sale"]
```

- **His app retries automatically**, so he normally does nothing.
- **Retries skip the pods' "sold out" memory.** Otherwise a pod could refuse him without asking Redis.
- **Nobody else can take his permit for 10 seconds.** Others see "all tickets are being claimed, a few may return".
- **After 10 seconds, the worker returns it once**, even if several workers run. If his very late retry collides with this, Postgres picks one winner.

The worker also repairs the counter from Postgres, leaving out tickets kept for the waitlist, but **only when no permits are reserved**, so a repair can never give away Rahul's ticket.

### Protecting Redis from overload

A million people should never become a million Redis calls. Waves cap arrivals at 50,000 per second, and the tickets should run out within the first few waves. After that, pods answer most requests themselves. If Redis still falls behind:

| Protection | Setting | Why |
|---|---|---|
| **Send commands in groups** (pipelining) | Always on | Required, not optional: without it, Redis fell short of 50,000 per second in our test |
| **Limit waiting requests** | 100 per pod | Extra buyers get "try again" at once instead of joining a growing queue |
| **Timeout** | 250 ms | A slow Redis can't freeze the pods. At the target load, over 99.9% of responses were faster. |
| **Circuit breaker** | Opens when half the calls time out over 1 second; tests again after 500 ms | Gives Redis time to recover |
| **No bypass to Postgres** | Always | The database must never face the crowd |

A timeout can hide a permit that Redis did grant. [When a reply gets lost](#when-a-reply-gets-lost) covers this.

Overload can make the sale slower, but it **can't cause overselling**.

### The Postgres claim

[`claim_batch`](poc/schema.sql), a Postgres function, does three things in one transaction: creates the orders, picks free tickets, and assigns them. This is the key query:

```sql
SELECT ticket_no FROM tickets
WHERE  sale_id = $1 AND order_id IS NULL
ORDER  BY ticket_no
LIMIT  $2
FOR UPDATE SKIP LOCKED;   -- don't wait for rows another batch is taking; use the next ones
```

**What gets locked?** Only the tickets being claimed, for a few milliseconds. Two batches never wait for the same ticket.

**How do batches form?** Each pod runs one batch at a time. Claims that arrive during a commit form the next batch, so batches grow under load without tuning. With 30 pods, the claim path **never uses more than 30 connections**, at any traffic level.

**Four rules the database enforces, even if our code has a bug:**

| Rule | Enforced by |
|---|---|
| There are only 10,000 tickets | Rows are created before the sale; the app has no permission to add or delete them *(permission rule designed, not built)* |
| A ticket has one owner | A single `order_id` column, plus a trigger that blocks owner swaps |
| One live order per account | Unique index on `(sale_id, user_id)` for held and paid orders |
| 1–4 tickets per order | `CHECK` constraint |

### The waitlist

1. When tickets sell out, buyers are asked whether they want to join. Nobody is added automatically.
2. Tickets from unpaid, cancelled or refunded orders are marked **kept for the waitlist**. The key query above and the counter reset must both skip them.
3. Each ticket is offered to the next person in line, who has a few minutes to accept. If they don't, it goes to the next person.

A ticket freed by the 10-second rule was never sold, so it returns to general sale instead. *The waitlist is designed, not built.*

### Payment and expiry

```mermaid
stateDiagram-v2
    [*] --> HELD: claim committed
    HELD --> PAID: payment approved
    HELD --> EXPIRED: 5 minutes passed
    HELD --> CANCELLED: buyer cancels
    PAID --> REFUNDED: refund
    EXPIRED --> [*]: ticket goes to waitlist
    CANCELLED --> [*]: ticket goes to waitlist
    REFUNDED --> [*]: ticket goes to waitlist
```

The dangerous moment is a payment arriving just as the hold expires. Both run `UPDATE ... WHERE status = 'HELD'` on the same row, so **exactly one succeeds**.

We avoid charging the loser by using this order: **authorise the card → mark the order PAID → capture the money**. If expiry won, we release the authorisation and the buyer is never charged. Methods with no authorise step, such as UPI, get an automatic refund instead.

## 5. Edge cases

### Overselling and lost tickets

| What happens | How we handle it |
|---|---|
| Two people want the last ticket | Redis grants one permit. If both get through, Postgres has one free row, so one wins. |
| 2 left, buyer wants 4 | "Only 2 left." Nothing is taken, and smaller orders can still succeed. |
| Redis fails over and forgets recent sales | It grants too many permits; Postgres rejects the extras. *(Tested)* |
| Redis is overloaded | Limit waiting requests, time out, and say "try again". Never fall through to Postgres. *(Waiting limit tested)* |
| Redis loses everything | Gate returns `PAUSED`. A worker sets the counter to the free tickets in Postgres, **minus those kept for the waitlist**, so other buyers can't take them. Then sales reopen. *(Pause and reset tested; leaving out waitlist tickets is designed, not built)* |
| Pod dies after the Redis permit, before the commit | The buyer's retry uses the same permit. If they don't retry within 10 seconds, the ticket goes back on sale. *(Tested)* |
| Counter repair runs while someone's permit is reserved | It doesn't: repair waits until no permits are reserved, so it can't give their ticket away. *(Tested)* |
| Redis evicts keys under memory pressure | `noeviction` is set. Redis runs only this workload. |
| Someone sends quantity `-5` | This would *add* stock. It's rejected by the API, the Lua script, and the database. *(Lua check tested)* |
| One bad order breaks a batch of 100 | Validate before batching. If a batch still fails on bad data, retry its orders one by one. |

### Retries and duplicates

| What happens | How we handle it |
|---|---|
| Double click, two tabs, two devices | One claim per user in Redis, and a unique index behind it. Every request returns the same order. *(Tested)* |
| Buyer who already has tickets clicks Buy again | Their mark is `WON`, which doesn't time out. Redis takes nothing and returns their order. *(Tested)* |
| Same, but Redis has forgotten them | Redis grants a permit, Postgres returns the existing order, and the permit goes back. *(Tested)* |
| Their order expires or is cancelled | The expiry worker clears the `WON` mark so they can buy again. *(Designed, not built)* |
| Connection drops during commit, so we don't know if it saved | Retry with the **same order ID**. If it saved, we get the existing order. *(Tested by killing connections)* |
| Buyer gets a timeout | They ask `GET /claim` or retry, and receive their real result. |
| Reply is lost after Redis grants a permit | The retry goes straight to Postgres and gets the ticket. *(Tested with a real timeout)* |
| The retry asks for a different quantity | The original quantity is used, so nobody can turn one permit into four tickets. *(Tested)* |
| Pod crashes after the commit, before telling Redis | The worker finds the order in Postgres and doesn't resell the ticket. *(Tested)* |
| Late retry arrives as the worker returns the permit | At worst there's one spare permit, which Postgres rejects. *(Tested with 2,000 buyers)* |
| We don't know whether a claim succeeded | Never guess. After 10 seconds, the worker checks Postgres before returning the permit. |
| Everyone retries at once | Random backoff, one request per second per pass, and the final "sold out" tells clients to stop. |

### Payment

| What happens | How we handle it |
|---|---|
| Payment and expiry at the same moment | One conditional update wins. *(Tested 10,000 times)* |
| Payment webhook arrives twice | The second finds the order already `PAID` and does nothing. |
| Webhook never arrives | A worker asks the provider before expiring any order with a payment in progress. |
| We crash after `PAID`, before capturing | The capture job is saved in the same transaction and retried with an idempotency key. |
| Capture fails for good | Alert staff and give the buyer a short window to pay another way. Then release the ticket. |
| Provider can't take 10,000 payments at once | Queue them within its rate limit and extend holds while they wait. Agree limits beforehand. |
| Provider is down | Extend all holds. No buyer loses a ticket because of our provider. |
| Card declined | The hold stays; the buyer can try another card until it expires. |

### Infrastructure

| What happens | How we handle it |
|---|---|
| Postgres primary dies | Commits wait for at least one of two standbys, so confirmed orders survive. The sale pauses during failover. |
| Postgres is down when a 10-second permit runs out | The worker can't check for an order, so it waits. It never returns a permit without checking. |
| One standby dies | The other is enough. With a single standby, its failure would freeze all sales. |
| Whole region lost | Pause the sale and restore in a second region. We don't sell from two regions, because that would split the source of truth. |
| A traffic spike kills pods | Waves cap the load; pods are scaled up 30 minutes early, since autoscaling can't react within 3 seconds. |
| Slow database | Each pod's queue is limited. When it is full, buyers get "try again" instead of a hang. |
| Clocks disagree | Edge clocks control sale start, Redis's clock the 10-second window, and Postgres's clock payment expiry. Phone clocks are never trusted. |
| Cache serves one buyer's result to another | Claim responses are `no-store`. Only the generic "sold out" page is cached. |

### People and fairness

| What happens | How we handle it |
|---|---|
| Bots | Bot check, verified phone, one pass per account. Random waves make speed worthless. |
| One account tries for more than 4 tickets | Redis and Postgres both refuse orders above 4, and Postgres allows one live order per account. *(Tested with 100 simultaneous orders)* |
| One person, many accounts | Limits per card and device. Suspicious orders are reviewed before tickets are issued. |
| Someone skips the edge and calls the API directly | API pods accept traffic only from the edge and check the pass again. |
| Stolen or shared entry pass | It is signed, short-lived and tied to the account. |
| Buyer closes the browser | The order stays in "My orders", and we email a payment link. |
| Unpaid tickets come back | They go to the **waitlist in order**, so there's no second stampede. |
| Sold out, but tickets later reappear | Wording is honest: "All tickets are reserved. Join the waitlist in case some aren't paid for." |
| Event cancelled | Bulk refund job. Safe to rerun, since each refund has its own ID. |

## 6. Why not something else?

| Option | Why not |
|---|---|
| One stock counter in Postgres | Never oversells, and would probably be fast enough if batched too. But it only counts tickets, so it can't stop two people being given the same one. Also, one stalled batch would block every other. |
| `SELECT` the stock, then `UPDATE` | Oversells: two buyers can both read "1 left". |
| Table lock or serializable transactions | Correct, but buyers block each other or fail and retry endlessly. |
| Redis only | Fast, but a failover can lose recent sales, and so oversell. |
| Distributed lock (Redlock) | Still one at a time, with timeouts that can expire mid-sale. |
| Kafka queue | Would work, but buyers wait on "processing" and we run another system. At 3,334 orders per second, batching is enough. |
| Split the Redis counter into shards | One counter handled 100,000 requests per second in our test. Shards would strand tickets: one says "sold out" while another has stock. |

## 7. Capacity

These are planning targets, to be confirmed by a full load test.

| Part | Size | Reason |
|---|---|---|
| Edge | CDN-managed | Absorbs the million-person crowd |
| API | 30 pods | 50k requests/s is about 1,700 per pod |
| Redis | 1 primary, 1 replica, disk snapshots off | A single counter, so one shard. It answered everything at twice the 50k target, but slowly enough that the 250 ms timeout would sometimes apply. Postgres can rebuild it, so it needs no snapshots. |
| Postgres | 8 cores, 1 primary, 2 standbys | 30 claim connections, short batches |

At these sizes, the claim path can run 30 batches at once. Even at a slow 50 ms per batch, that is 600 batches per second. Batches need to average only **6 orders** to reach 3,334 per second, and they can hold 100.

## 8. Running the sale

**Before:** load test at twice the expected traffic, and rehearse Redis and Postgres failovers during the test. Freeze deployments for 24 hours. Agree payment limits with the provider.

**Controls:** one switch moves the sale between `SCHEDULED → ON_SALE → WAITLIST → CLOSED`, with `PAUSED` available at any time. Every claim checks it.

**Watch:**

| Signal | Act when |
|---|---|
| Tickets owned minus tickets promised | **Not 0: page immediately and pause the sale** |
| Permits granted but not committed | Above 500 for 2 seconds |
| Claim time, 99th percentile | Above 1 second |
| Redis timeouts or "try again" replies | Above 1% of requests |
| Paid orders without captured money | Any older than 5 minutes |

## 9. Proof

The [`poc`](poc) folder runs the Redis script and Postgres function above. [`test.js`](poc/test.js) audits the whole database after each sale scenario.

| # | Scenario | Result |
|---|---|---|
| 0 | *One stock counter, **without batching*** | *Usually 10–14 s; 38 s at worst. Shows the cost of one transaction per sale. Not a fair comparison with our batched design; we didn't test a batched counter* |
| 1 | 100k buyers in waves, 10% double-clicking (24 runs) | 10,000 sold every time. **20 runs took 1.3–2.9 s; 4 took 3.3–4.4 s** |
| 1b | Same crowd, all in one instant, no waves | 10,000 sold every time, in 2.5–6.3 s |
| 2 | Orders of 1–4 tickets | 10,000 sold, none left over |
| 3 | **Redis hands out 25,000 permits** | Exactly 10,000 sold |
| 4 | **131–314 database connections killed mid-sale** | Exactly 10,000 sold, in 2.2–6.1 s |
| 5 | **Payment and expiry race on all 10,000 orders** | One winner every time |
| 6 | Same user hits 30 pods at once | 1 order created |
| 7 | Quantity of -5 | Rejected, stock unchanged |
| 8 | Redis loses all data | Gate pauses; worker rebuilds the counter |
| 9 | **Reply lost, buyer retries after everything else sold** | Gets the reserved ticket |
| 10 | **Reply lost, buyer never retries** | Back on sale after 10 s; the next buyer gets it |
| 11 | Server crashes after saving, before telling Redis | Ticket not resold |
| 12 | 2,000 late retries race two workers | Exactly 10,000 sold |
| 13 | Buyer with 4 tickets clicks Buy again, even after Redis forgets them | No extra tickets; counter unchanged |
| 14 | One account sends 100 orders at once, bypassing Redis | 1 order, never more than 4 tickets |

No run ever oversold. Timing is less certain: one laptop runs the buyers, pods, Redis and Postgres together, so a busy machine can miss 3 seconds. Production hardware needs its own test.

### Can Redis handle 50,000 requests per second?

**Yes, as long as commands are pipelined.** We ran `gate.lua` at a fixed rate over 30 connections, one per pod. Latency counts from when each request was *due*, so delays aren't hidden. Except in the all-granted run, every run granted exactly 10,000 permits.

| Load | Answered | Median | 99th percentile | Slowest |
|---|---|---|---|---|
| **50k/s for 30 s** (3 runs) | **All 4.5 million** | 3 ms | 30–58 ms | 185 ms |
| 50k/s for 30 s, every request granted | All 1.5 million | 7 ms | 93 ms | 164 ms |
| 100k/s for 8–10 s (5 runs) | All | 7–13 ms | 180–607 ms | 793 ms |
| 150k/s for 10 s, **no waiting limit** | All, but 5 s late | 3,687 ms | **7,928 ms** | 8,784 ms |
| 150k/s for 10 s, **100 waiting per pod** | 77%; the rest told "try again" | 20 ms | **56 ms** | 138 ms |
| Maximum speed, **no pipelining** (earlier script) | **35–49k/s** | 1–6 ms | not measured | not measured |

Three lessons. Pipelining is what makes the target reachable. Limiting the queue prevents a collapse under overload: the 99th percentile fell from 8 seconds to 56 ms. And protecting lost replies has a cost: in alternating runs at 100k/s, the 99th percentile rose from 65–111 ms to 180–607 ms. At our 50k/s target, that's a fair price.

### Run it yourself

You need Docker and Node 20+. Use throwaway databases only: the tests **erase everything** in the Postgres and Redis they connect to.

```bash
docker run -d --name fs-pg -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17 -c max_connections=200
docker run -d --name fs-redis -p 56379:6379 redis:7
cd poc && npm install && npm test
node redis-load.js 50000 30 10000        # requests/s, seconds, tickets
node redis-load.js 150000 10 10000 100   # the last number limits waiting requests
```

On a busy or slow machine, the `under 3 s` check can fail. The no-oversell checks should always pass.

### Limits of this proof

**What this doesn't prove:** everything ran on one 8-core laptop, with no real network, standby databases or payment provider. Times will vary by machine. The load figures were measured with the load generator and Redis in Docker on the same machine, and cover Redis alone, not the full request path. We built the inventory core; the worker that returns permits exists only as test code. The edge, waves (simulated in the test), payment flow, pods' "sold out" memory, Redis timeout and circuit breaker are designed but not built.

## 10. What I left out

- **Reserved seats.** The same design works with one row per seat. Buyers choose a section, and we assign the seats. Letting thousands of people click the same front-row seat would just make them fail and retry.
- **Several price levels.** Give each its own Redis counter and set of ticket rows.
- **Resale and ticket transfer.** Separate products that don't affect the 3 seconds.
