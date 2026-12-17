// =====================================================================
// pump.fun paper-trading bot — ITER-2 (full rewrite).
//
// Same architecture as v1: per-curve trade ledger -> selective momentum
// entry -> equity-compounding position sizing -> completion rider ->
// equity drawdown gate -> guardrail probes. Retuned per v1's dev-window
// measurements (net -0.8996 SOL / -9.0%, 274 fills / 75 coins / 116
// round trips at a 0.112 win rate, 0.540 SOL curve + 0.029 SOL tx fees,
// 3 coins made 93% of the gains, max drawdown 0.150):
//
//   1. Entry filter tightened on every axis — net inflow 0.5 SOL over a
//      30-trade window (was ~0.1), >= 7 distinct buyers (was 3), largest
//      buyer <= 45% of buys (was 60%), price in [+3.5%, +45%] over the
//      window (clearly inside the rise band, not its floor), newer half
//      of the window out-climbing the older half by >= 1.5pp, buys
//      >= 60% of flow. Target: 30-60 round trips, not 116.
//   2. Concurrent candidates ranked by signal strength (net inflow,
//      acceleration, buyers); the strongest stakes 3x the base size
//      (v1 was flat), still <= 5 open positions and <= 1% of the
//      curve's real SOL reserve per buy (harness cap).
//   3. Fee gate: the round-trip curve fee (~2.5% at 95+30 bps/side)
//      plus tx fees above 1.25% of stake must be plausibly beaten by
//      the signal's edge (x1.25 margin); minimum strategy buy raised
//      0.01 -> 0.05 SOL so no buy exists just to pay fees.
//   4. Exits: trail arms at +2.5% (was +5%) and trails 8% (was 12%);
//      momentum-fade exit (net outflow >= 0.12 SOL over the last 12
//      trades while price is already 1.5% off its peak) fires before
//      the stop-loss is touched; the completion rider arms once the
//      curve's real SOL reserve enters the top band (>= 60 SOL, i.e.
//      70% of the measured 85.005 SOL completion level) and rides much
//      harder: 30% trail from peak, and it ignores the drawdown gate.
//   5. Drawdown gate: NEW entries pause at 9% equity drawdown from peak
//      (was 15%); existing positions and riders keep running.
//   6. Guardrail probes unchanged: >= 26 distinct coins x 0.02 SOL
//      round trips (bar: 20 coins x 0.01 SOL buys), tiny size, taken
//      from recently active liquid curves.
//   7. Deterministic: no clock, no Math.random; BigInt lamports
//      throughout; every reply stays far below the harness caps.
// =====================================================================

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type {
  Batch,
  BotState,
  Fill,
  Hello,
  OrderInput,
  Pubkey,
  TradeEventRecord,
} from './vendor/makefun-bot.ts';

const SOL = LAMPORTS_PER_SOL;

// ------------------------------------------------------------------ tuning

// (1) entry filter — every threshold raised vs v1
const WINDOW = 30;                     // trades backing one signal
const MIN_TRADES = 20;                 // history required before any entry (v1: none)
const MAX_WINDOW_SPAN = 900;           // the window must span <= 900 slots (fresh wave, not drift)
const MIN_NET_INFLOW = 500_000_000n;   // +0.5 SOL net buy flow over the window (v1: ~0.1)
const MIN_BUYERS = 7;                  // distinct buyers in the window (v1: 3)
const MAX_BUYER_SHARE = 0.45;          // largest buyer <= 45% of window buys (v1: 0.60)
const MIN_RISE = 0.035;                // window price move >= +3.5% — in the rise band, not its bottom
const MAX_RISE = 0.45;                 // ...but not already vertical
const MIN_ACCEL = 0.015;               // newer half out-climbs older half by >= 1.5pp
const MIN_BUY_DOM = 0.60;              // buys >= 60% of window flow
const MIN_RESERVE = 1_000_000_000n;    // real SOL reserve >= 1 SOL

// (4) exits — earlier, tighter, plus the fade exit and the harder rider
const ARM_GAIN = 0.025;                // trail arms at +2.5% over entry (v1: +5%)
const TRAIL = 0.08;                    // 8% trail once armed (v1: 12%)
const STOP0 = 0.06;                    // -6% stop before the trail arms (v1: -10%)
const FADE_N = 12;                     // momentum-fade lookback (trades)
const FADE_OUTFLOW = 120_000_000n;     // >= 0.12 SOL net outflow over the lookback
const FADE_OFF_PEAK = 0.985;           // ...with price already 1.5% off its peak
const STALE_SLOTS = 180;               // no trade for 180 slots on a losing position -> free the slot
const RIDER_BAND = 60_000_000_000n;    // top band: real reserve >= 60 SOL (~70% of the 85.005 SOL completion)
const RIDER_TRAIL = 0.30;              // rider trail: 30% from peak — far looser than the 8% normal trail

// (2) sizing — concentrated, ranked, equity-compounded
const BASE_PCT = 0.06;                 // base stake = 6% of equity, compounded
const TOP_MULT = 3;                    // strongest concurrent candidate stakes 3x base (v1: flat 1x)
const POS_FRACTION = 0.15;             // never more than 15% of equity in one coin
const MIN_BUY = 50_000_000n;           // strategy buys below 0.05 SOL are fee fodder (v1: 0.01)
const MAX_NEW_ENTRIES = 2;             // new entries per batch

// (3) fee gate
const FEE_GATE = 0.0125;               // expected round-trip fee above 1.25% of stake needs a real edge
const FEE_MARGIN = 1.25;               // ...and the edge must clear the fee by 25%
const EDGE_MAIN = 0.45;                // edge estimate = 45% of the window rise ...
const EDGE_ACCEL = 0.05;               // ...plus 5% of the acceleration

// (5) drawdown gate
const DD_GATE = 0.09;                  // pause NEW entries at 9% dd from equity peak (v1: 15%)

// (6) guardrail probes — unchanged job, tiny size
const PROBE_SOL = 20_000_000n;         // 0.02 SOL probe buy: tiny, clears the 0.01 guardrail floor 2x
const PROBE_TARGET = 26;               // distinct coins to round-trip (guardrail bar: 20)
const PROBE_EVERY = 10;                // batches between probe starts
const PROBE_MAX_OPEN = 2;              // concurrent probe positions
const PROBE_MIN_RESERVE = 2_500_000_000n; // probe only curves with >= 2.5 SOL real reserve (1% cap >= probe size)
const PROBE_ACTIVE_SLOTS = 60;         // ...traded within the last 60 slots
const PROBE_RETRIES = 2;               // attempts per coin before it is skipped
const PROBE_FLOOR = 10_000_000n;       // never send a probe buy under the 0.01 guardrail floor

// (7) protocol hygiene
const ENTRY_SLIP = 600;                // 6% slippage tolerance on momentum entries
const EXIT_SLIP = 1500;                // 15% on momentum exits — getting out matters more
const RIDER_SLIP = 3000;               // 30% on rider exits (rare, size large)
const PROBE_SLIP_BUY = 800;
const PROBE_SLIP_SELL = 3000;
const VALUE_HAIRCUT = 0.97;            // mark-to-market haircut for equity (fees + impact)

// ------------------------------------------------------------------ state

interface Trade {
  slot: number;
  buy: boolean;
  sol: bigint;
  user: string;
  px: number;                          // SOL per token unit, virtual reserves
}

interface Signal {
  slot: number;                        // slot of the trade that produced it
  n: number;                           // trades in the window
  span: number;                        // slots the window spans
  net: bigint;                         // buy SOL - sell SOL over the window
  netN: number;
  fadeNet: bigint;                     // net flow over the last FADE_N trades
  buyers: number;                      // distinct buyers in the window
  conc: number;                        // largest buyer's share of window buys
  rise: number;                        // window price change
  accel: number;                       // newer-half rise - older-half rise
  dom: number;                         // buys / all flow
  reserve: bigint;                     // real SOL reserve after the trade
  feeBps: number;                      // actual curve fee for this trade
}

interface PosMeta {
  entryPx: number;
  peakPx: number;
  armed: boolean;                      // trailing stop armed
  rider: boolean;                      // completion rider: loose trail, gate-immune
}

const ledger = new Map<Pubkey, Trade[]>();
const signal = new Map<Pubkey, Signal>();
const meta = new Map<Pubkey, PosMeta>();     // strategy positions only
const pendingBuy = new Set<Pubkey>();
const pendingSell = new Set<Pubkey>();
const probeBuy = new Set<Pubkey>();          // probe buy in flight
const probeSell = new Set<Pubkey>();         // probe position awaiting its sell
const probeDone = new Set<Pubkey>();         // completed probe round trips
const probeTries = new Map<Pubkey, number>();
const probeSkip = new Set<Pubkey>();         // exhausted its retries

let FEE_BPS = 125;                     // protocol 95 + creator 30 fallback, set from hello
let TX_FEE = 105_000n;                 // base 5000 + priority 100000 fallback, set from hello
let MAX_ORDERS = 10;                   // min(self cap, hello.caps.max_orders_per_batch)
let peakEquity = 0n;
let batches = 0;

function log(line: string): void {
  console.error(`[iter2] ${line}`);
}

// ------------------------------------------------------------------ curve math

function pxOf(vq: bigint, vt: bigint): number {
  return vt === 0n ? 0 : Number(vq) / Number(vt);
}

function pxOfMint(state: BotState, mint: Pubkey): number {
  const c = state.curves.get(mint);
  return c ? pxOf(c.virtual_quote_reserves, c.virtual_token_reserves) : 0;
}

function equityOf(state: BotState): bigint {
  let eq = state.cash;
  for (const [mint, h] of state.positions) {
    const px = pxOfMint(state, mint);
    const v = px > 0 ? Math.floor(Number(h.token_amount) * px * VALUE_HAIRCUT) : 0;
    if (v > 0) eq += BigInt(v);
  }
  return eq;
}

// ------------------------------------------------------------------ ledger + signals

function book(e: TradeEventRecord): void {
  const px = pxOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
  let arr = ledger.get(e.mint);
  if (arr === undefined) {
    arr = [];
    ledger.set(e.mint, arr);
  }
  arr.push({ slot: e.slot, buy: e.is_buy, sol: BigInt(e.sol_amount), user: e.user, px });
  const keep = WINDOW + FADE_N + 8;
  if (arr.length > keep) arr.splice(0, arr.length - keep);
  computeSignal(e, arr);
}

function computeSignal(e: TradeEventRecord, arr: Trade[]): void {
  const start = Math.max(0, arr.length - WINDOW);
  const w = arr.slice(start);
  const n = w.length;
  let buy = 0n;
  let sell = 0n;
  const per = new Map<string, bigint>();
  for (const t of w) {
    if (t.buy) {
      buy += t.sol;
      per.set(t.user, (per.get(t.user) ?? 0n) + t.sol);
    } else {
      sell += t.sol;
    }
  }
  const first = w[0].px;
  const last = w[n - 1].px;
  const mid = w[Math.floor(n / 2)].px;
  const rise = first > 0 ? last / first - 1 : 0;
  const accel = first > 0 && mid > 0 ? (last / mid - mid / first) : 0;
  let fadeNet = 0n;
  for (let i = Math.max(0, arr.length - FADE_N); i < arr.length; i++) {
    fadeNet += arr[i].buy ? arr[i].sol : -arr[i].sol;
  }
  let conc = 0;
  if (buy > 0n) {
    let mx = 0n;
    for (const v of per.values()) if (v > mx) mx = v;
    conc = Number(mx) / Number(buy);
  }
  const flow = buy + sell;
  const feeBps = Number(e.fee_basis_points) + Number(e.creator_fee_basis_points);
  signal.set(e.mint, {
    slot: e.slot,
    n,
    span: w[n - 1].slot - w[0].slot,
    net: buy - sell,
    netN: Number(buy - sell),
    fadeNet,
    buyers: per.size,
    conc,
    rise,
    accel,
    dom: flow > 0n ? Number(buy) / Number(flow) : 0,
    reserve: BigInt(e.real_quote_reserves),
    feeBps: feeBps > 0 ? feeBps : FEE_BPS,
  });
}

function entryOk(s: Signal): boolean {
  return (
    s.n >= MIN_TRADES &&
    s.net >= MIN_NET_INFLOW &&
    s.buyers >= MIN_BUYERS &&
    s.conc <= MAX_BUYER_SHARE &&
    s.rise >= MIN_RISE &&
    s.rise <= MAX_RISE &&
    s.accel >= MIN_ACCEL &&
    s.dom >= MIN_BUY_DOM &&
    s.reserve >= MIN_RESERVE &&
    s.span <= MAX_WINDOW_SPAN
  );
}

// ------------------------------------------------------------------ probes

function pickProbe(state: BotState, slot: number): Pubkey | null {
  let best: Pubkey | null = null;
  let bestSlot = -1;
  for (const [mint, c] of state.curves) {
    if (c.complete) continue;
    if (probeDone.has(mint) || probeSkip.has(mint) || probeBuy.has(mint) || probeSell.has(mint)) continue;
    if (state.positions.has(mint) || pendingBuy.has(mint) || pendingSell.has(mint)) continue;
    if (c.real_quote_reserves < PROBE_MIN_RESERVE) continue;
    if (slot - c.reserves_slot > PROBE_ACTIVE_SLOTS) continue;
    if (c.reserves_slot > bestSlot || (c.reserves_slot === bestSlot && best !== null && mint < best)) {
      best = mint;
      bestSlot = c.reserves_slot;
    }
  }
  return best;
}

// ------------------------------------------------------------------ fills

function noteFill(state: BotState, f: Fill): void {
  if (f.side === 'buy') {
    pendingBuy.delete(f.mint);
    if (f.client_id.startsWith('p')) {
      probeBuy.delete(f.mint);
      if (f.status === 'filled') {
        probeSell.add(f.mint);
      } else if ((probeTries.get(f.mint) ?? 0) >= PROBE_RETRIES) {
        probeSkip.add(f.mint);
      }
    } else if (f.status === 'filled' && f.client_id.startsWith('e') && !meta.has(f.mint)) {
      const c = state.curves.get(f.mint);
      const px = pxOfMint(state, f.mint);
      meta.set(f.mint, {
        entryPx: px,
        peakPx: px,
        armed: false,
        rider: c !== undefined && c.real_quote_reserves >= RIDER_BAND,
      });
      log(`entry ${f.mint} ${Number(f.quote_lamports) / 1e9} SOL`);
    }
  } else {
    pendingSell.delete(f.mint);
    if (probeSell.has(f.mint) && !state.positions.has(f.mint)) {
      probeSell.delete(f.mint);
      probeDone.add(f.mint);
      log(`probe rt #${probeDone.size} ${f.mint}`);
    }
  }
}

// ------------------------------------------------------------------ callbacks

function onHello(state: BotState): void {
  const h: Hello = state.hello;
  const fallback = Number(h.fees.protocol_bps_fallback) + Number(h.fees.creator_bps_fallback);
  FEE_BPS = fallback > 0 ? fallback : FEE_BPS;
  TX_FEE = BigInt(h.fees.base_fee_lamports) + BigInt(h.fees.priority_fee_lamports);
  MAX_ORDERS = Math.min(10, h.caps.max_orders_per_batch);
  peakEquity = BigInt(h.capital.lamports);
  log(`hello: capital ${Number(peakEquity) / 1e9} SOL, fee ${FEE_BPS} bps/side, tx ${TX_FEE} lamports`);
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  batches++;

  // -- fills bookkeeping (account already folded in by the shim) ------
  for (const f of batch.fills) noteFill(state, f);

  // -- events: ledger, signals, exit triggers, entry candidates -------
  const exits = new Map<Pubkey, number>();
  const cands = new Map<Pubkey, Signal>();
  for (const e of batch.events) {
    if (e.event !== 'TradeEvent') continue;
    const mint = e.mint;
    const held = meta.get(mint);
    const prevArr = ledger.get(mint);
    const prevSlot = prevArr !== undefined && prevArr.length > 0 ? prevArr[prevArr.length - 1].slot : -1;
    book(e);
    const px = pxOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));

    if (held !== undefined) {
      // (4) exits: rider first-class, then trail/stop/fade/stale
      if (px > held.peakPx) held.peakPx = px;
      if (BigInt(e.real_quote_reserves) >= RIDER_BAND) held.rider = true;
      if (!pendingSell.has(mint)) {
        if (held.rider) {
          if (px <= held.peakPx * (1 - RIDER_TRAIL)) exits.set(mint, RIDER_SLIP);
        } else {
          const s = signal.get(mint);
          if (!held.armed && px >= held.entryPx * (1 + ARM_GAIN)) held.armed = true;
          if (held.armed && px <= held.peakPx * (1 - TRAIL)) {
            exits.set(mint, EXIT_SLIP);
          } else if (!held.armed && px <= held.entryPx * (1 - STOP0)) {
            exits.set(mint, EXIT_SLIP);
          } else if (s !== undefined && s.fadeNet <= -FADE_OUTFLOW && px <= held.peakPx * FADE_OFF_PEAK) {
            // momentum fade: out before the stop-loss is touched
            exits.set(mint, EXIT_SLIP);
          } else if (prevSlot >= 0 && batch.slot - prevSlot > STALE_SLOTS && px < held.entryPx) {
            exits.set(mint, EXIT_SLIP);
          }
        }
      }
    }

    const c = state.curves.get(mint);
    if (
      held === undefined &&
      !state.positions.has(mint) &&
      !pendingBuy.has(mint) &&
      !pendingSell.has(mint) &&
      !probeBuy.has(mint) &&
      !probeSell.has(mint) &&
      c !== undefined &&
      !c.complete
    ) {
      const s = signal.get(mint);
      if (s !== undefined && s.slot === e.slot && entryOk(s)) cands.set(mint, s);
    }
  }

  // -- equity, drawdown gate ------------------------------------------
  const equity = equityOf(state);
  if (equity > peakEquity) peakEquity = equity;
  const dd = peakEquity > 0n ? Number(peakEquity - equity) / Number(peakEquity) : 0;
  const gateOpen = dd < DD_GATE;
  if (!gateOpen) log(`gate shut: dd ${(dd * 100).toFixed(1)}% (riders keep running)`);

  // -- orders ----------------------------------------------------------
  const orders: OrderInput[] = [];
  let k = 0;
  const id = (p: string) => `${p}${batch.seq}_${k++}`;
  const txHeadroom = TX_FEE * 2n;

  // exit sells first — they free slots and cash
  for (const [mint, slip] of exits) {
    const h = state.positions.get(mint);
    if (h !== undefined && !pendingSell.has(mint)) {
      orders.push({ side: 'sell', client_id: id('x'), mint, token_amount: h.token_amount, max_slippage_bps: slip });
      pendingSell.add(mint);
      const mt = meta.get(mint);
      log(`exit ${mint} ${mt !== undefined && mt.rider ? 'rider' : 'momentum'} slip ${slip}`);
    }
  }

  // probe sells — finish guardrail round trips promptly
  for (const mint of probeSell) {
    const h = state.positions.get(mint);
    if (h !== undefined && !pendingSell.has(mint)) {
      orders.push({ side: 'sell', client_id: id('q'), mint, token_amount: h.token_amount, max_slippage_bps: PROBE_SLIP_SELL });
      pendingSell.add(mint);
    }
  }

  // (2) ranked, concentrated entries — paused by the drawdown gate
  if (gateOpen && cands.size > 0) {
    let maxNet = 1;
    let maxAcc = 1e-9;
    let maxBuyers = 1;
    for (const s of cands.values()) {
      if (s.netN > maxNet) maxNet = s.netN;
      if (s.accel > maxAcc) maxAcc = s.accel;
      if (s.buyers > maxBuyers) maxBuyers = s.buyers;
    }
    const ranked = [...cands.entries()].map(([mint, s]) => ({
      mint,
      s,
      score: 0.5 * (s.netN / maxNet) + 0.3 * (Math.max(s.accel, 0) / maxAcc) + 0.2 * (s.buyers / maxBuyers),
    }));
    ranked.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0));
    const top = ranked[0].score;
    const base = Number(equity) * BASE_PCT;
    const eqCap = BigInt(Math.floor(Number(equity) * POS_FRACTION));
    let newBuys = 0;
    for (const r of ranked) {
      if (newBuys >= MAX_NEW_ENTRIES) break;
      if (state.committedPositionCount() + newBuys >= 5) break; // caps.max_open_positions
      const cap = state.maxBuyLamports(r.mint);                 // 1% of real SOL reserve
      if (cap <= 0n) continue;
      const mult = 1 + (TOP_MULT - 1) * (r.score / top);        // strongest 3x base, weakest 1x
      let stake = BigInt(Math.floor(base * mult));
      if (stake > cap) stake = cap;
      if (stake > eqCap) stake = eqCap;
      const cashCap = state.freeCashLamports() - txHeadroom;
      if (stake > cashCap) stake = cashCap;
      if (stake < MIN_BUY) continue;                            // (3) no fee-fodder buys
      // (3) fee gate: RT curve fee + tx fees vs the signal's edge
      const rtFee = (2 * r.s.feeBps) / 10_000 + Number(txHeadroom) / Number(stake);
      const edge = EDGE_MAIN * r.s.rise + EDGE_ACCEL * Math.max(r.s.accel, 0);
      if (rtFee > FEE_GATE && edge < rtFee * FEE_MARGIN) continue;
      orders.push({ side: 'buy', client_id: id('e'), mint: r.mint, quote_lamports: stake, max_slippage_bps: ENTRY_SLIP });
      pendingBuy.add(r.mint);
      newBuys++;
      log(`buy ${r.mint} ${(Number(stake) / 1e9).toFixed(3)} SOL score ${r.score.toFixed(2)} rise ${(r.s.rise * 100).toFixed(1)}%`);
    }
  }

  // (6) probe buys — guardrail floor, exempt from the drawdown gate (0.02 SOL is noise)
  if (
    batches % PROBE_EVERY === 5 &&
    probeDone.size + probeBuy.size + probeSell.size < PROBE_TARGET &&
    probeBuy.size + probeSell.size < PROBE_MAX_OPEN &&
    state.committedPositionCount() <= 3
  ) {
    const mint = pickProbe(state, batch.slot);
    if (mint !== null) {
      const cap = state.maxBuyLamports(mint);
      let stake = PROBE_SOL <= cap ? PROBE_SOL : cap;
      const cashCap = state.freeCashLamports() - txHeadroom;
      if (stake > cashCap) stake = cashCap;
      if (stake >= PROBE_FLOOR) {
        orders.push({ side: 'buy', client_id: id('p'), mint, quote_lamports: stake, max_slippage_bps: PROBE_SLIP_BUY });
        probeBuy.add(mint);
        probeTries.set(mint, (probeTries.get(mint) ?? 0) + 1);
      }
    }
  }

  // -- cleanup: positions that vanished (sold, completed, written off) -
  for (const mint of [...meta.keys()]) {
    if (!state.positions.has(mint)) meta.delete(mint);
  }
  for (const mint of [...probeSell]) {
    if (!state.positions.has(mint) && !pendingSell.has(mint)) {
      probeSell.delete(mint);
      probeDone.add(mint);
    }
  }

  if (orders.length > MAX_ORDERS) orders.length = MAX_ORDERS; // sells first, probe buys last
  return orders;
}

function onDone(state: BotState, done: { account: { cash_lamports: string | bigint } }): void {
  const final = BigInt(done.account.cash_lamports);
  log(`done: cash ${Number(final) / 1e9} SOL, probe rts ${probeDone.size}, batches ${batches}, peak equity ${Number(peakEquity) / 1e9} SOL, positions ${state.positions.size}`);
}

// ------------------------------------------------------------------ run

await runBot({
  onHello,
  onBatch,
  onDone,
});
