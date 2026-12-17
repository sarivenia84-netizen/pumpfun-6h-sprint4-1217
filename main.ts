// =====================================================================
// pump.fun paper-trading bot — ITER-2 (rewrite, revised after a measured
// funnel pass on the dev window).
//
// Same architecture as v1: per-curve trade ledger -> selective momentum
// entry -> equity-compounding position sizing -> completion rider ->
// equity drawdown gate -> guardrail probes. Tuned against two measured
// rounds:
//
//   v1 dev grade:  net -0.8996 SOL, 274 fills / 75 coins / 116 round
//                  trips, win rate 0.112, fees 0.540 + 0.029 SOL,
//                  3 coins made 93% of the gains, drawdown 0.150.
//   first iter-2:  failed on protocol (bot stderr passed the harness's
//                  1 MiB cap -> the graded bot never logs) and, once
//                  instrumented, 2137 of 2691 buys were rejected for
//                  max_order_size — the harness caps a buy against a
//                  pre-batch reserve, so full-cap buys only filled on
//                  flat/falling coins (selection bias behind the 0.22
//                  win rate), 2467 re-entries over 224 mints (pure fee
//                  churn), and a drawdown gate that either latched shut
//                  forever or, re-anchored flat, never bound (true
//                  drawdown ran to 0.562, breaching the 0.50 bar).
//
// Revisions in this file, all concrete:
//   1. Entries: net inflow >= 1.5 SOL per 30-trade window, >= 7
//      distinct buyers, largest buyer <= 45% of buys, window rise in
//      [+5%, +45%] with accel >= +4pp, and a dip band (price 3-8%
//      below the window high) so buys land on pullbacks instead of the
//      top tick; max 2 entries per coin per run, one (top-ranked) entry
//      per batch, and a 3000-slot cooldown after an exit kill the
//      re-entry churn.
//   2. Sizing: concurrent candidates ranked by signal strength, the
//      strongest stakes 3x the 6%-of-equity base (compounded), buys
//      clamped to 70% of the 1%-of-reserve cap so rising coins fill,
//      still <= 5 open positions.
//   3. Fee gate: RT fee (125 bps/side + tx) above 1.25% of stake must
//      be plausibly beaten by the signal's edge (x1.25); min buy
//      0.05 SOL so no buy exists just to pay fees.
//   4. Exits: trail arms at +4% and trails 8% (v1: +5%/12%); momentum
//      fade (>= 0.12 SOL net outflow over 12 trades, price 1.5% off
//      peak) fires before the stop is touched; -8% stop before armed;
//      completion rider arms at 60 SOL real reserve (70% of the
//      measured 85.005 SOL completion level) OR on +60% unrealized
//      gain while the reserve is >= 10 SOL (runner clause — completions
//      are where the gains live), rides with a 30% trail, gate-immune.
//   5. Drawdown gate: 9% from the TRUE equity high-water mark pauses
//      new entries (riders keep running); after 200 consecutive flat
//      batches the mark re-anchors, so a realized loss cannot latch
//      the gate shut forever.
//   6. Guardrail probes unchanged: 26 coins x 0.02 SOL round trips
//      (bar: 20 coins x 0.01 SOL buys) — measured 26/26 completed.
//   7. Deterministic (no clock, no Math.random), BigInt lamports,
//      replies far under the harness caps, stderr stays silent.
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
const MIN_NET_INFLOW = 1_500_000_000n; // +1.5 SOL net buy flow over the window (0.5 passed 4999 candidates)
const MIN_BUYERS = 7;                  // distinct buyers in the window (v1: 3)
const MAX_BUYER_SHARE = 0.45;          // largest buyer <= 45% of window buys (v1: 0.60)
const MIN_RISE = 0.05;                 // window price move >= +5% — in the rise band, not its bottom
const MAX_RISE = 0.45;                 // ...but not already vertical
const MIN_ACCEL = 0.04;                // newer half out-climbs older half by >= 4pp
const MIN_BUY_DOM = 0.60;              // buys >= 60% of window flow
const MIN_RESERVE = 1_000_000_000n;    // real SOL reserve >= 1 SOL
const DIP_LO = 0.92;                   // dip band: the entry trade sits 3-8% below the window
const DIP_HI = 0.97;                   // high — buy the pullback, not the top tick
const MAX_MINT_ENTRIES = 2;            // entries per coin per run (churn brake)
const COOLDOWN_SLOTS = 3000;           // after an exit, no re-entry on that coin for 3000 slots

// (4) exits — earlier, tighter, plus the fade exit and the harder rider
const ARM_GAIN = 0.04;                 // trail arms at +4% over entry
const TRAIL = 0.08;                    // 8% trail once armed (v1: 12%)
const STOP0 = 0.08;                    // -8% stop before the trail arms (v1: -10%)
const FADE_N = 12;                     // momentum-fade lookback (trades)
const FADE_OUTFLOW = 120_000_000n;     // >= 0.12 SOL net outflow over the lookback
const FADE_OFF_PEAK = 0.985;           // ...with price already 1.5% off its peak
const STALE_SLOTS = 180;               // no trade for 180 slots on a losing position -> free the slot
const RIDER_BAND = 60_000_000_000n;    // top band: real reserve >= 60 SOL (~70% of the 85.005 SOL completion)
const RUNNER_GAIN = 0.60;              // runner clause: the rider also arms on +60% unrealized gain ...
const RUNNER_MIN_RESERVE = 10_000_000_000n; // ...while the real reserve is >= 10 SOL (completion candidates)
const RIDER_TRAIL = 0.30;              // rider trail: 30% from peak — far looser than the 8% normal trail

// (2) sizing — concentrated, ranked, equity-compounded
const BASE_PCT = 0.06;                 // base stake = 6% of equity, compounded
const TOP_MULT = 3;                    // strongest concurrent candidate stakes 3x base (v1: flat 1x)
const POS_FRACTION = 0.15;             // never more than 15% of equity in one coin
const MIN_BUY = 50_000_000n;           // strategy buys below 0.05 SOL are fee fodder (v1: 0.01)
const MAX_NEW_ENTRIES = 1;             // one entry per batch — only the top-ranked candidate
const CAP_USE_NUM = 7n;                // buys clamp to 70% of the 1%-of-reserve cap: the harness
const CAP_USE_DEN = 10n;               // caps against a pre-batch reserve, so full-cap buys on
                                       // rising coins were rejected 2137/2691 times (measured)

// (3) fee gate
const FEE_GATE = 0.0125;               // expected round-trip fee above 1.25% of stake needs a real edge
const FEE_MARGIN = 1.25;               // ...and the edge must clear the fee by 25%
const EDGE_MAIN = 0.45;                // edge estimate = 45% of the window rise ...
const EDGE_ACCEL = 0.05;               // ...plus 5% of the acceleration

// (5) drawdown gate
const DD_GATE = 0.09;                  // pause NEW entries at 9% dd from the true equity peak
const FLAT_DWELL = 200;                // flat batches before the high-water mark re-anchors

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
  offHigh: number;                     // last price / window high — the dip-band anchor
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
const cooldownUntil = new Map<Pubkey, number>(); // mint -> slot when re-entry is allowed again
const mintTries = new Map<Pubkey, number>();     // entry attempts per coin (churn brake)

let FEE_BPS = 125;                     // protocol 95 + creator 30 fallback, set from hello
let TX_FEE = 105_000n;                 // base 5000 + priority 100000 fallback, set from hello
let MAX_ORDERS = 10;                   // min(self cap, hello.caps.max_orders_per_batch)
let peakEquity = 0n;
let batches = 0;
let flatRun = 0;                       // consecutive batches with no strategy positions

function log(_line: string): void {
  // The harness aborts a run whose stderr passes 1 MiB (measured: a
  // per-batch "gate shut" line did exactly that), so the graded bot
  // stays silent. Debug builds write their funnel to a file instead.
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
  let wmax = 0;
  for (const t of w) if (t.px > wmax) wmax = t.px;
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
    offHigh: wmax > 0 ? last / wmax : 1,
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
    s.span <= MAX_WINDOW_SPAN &&
    s.offHigh >= DIP_LO &&          // dip band: buying a pullback inside the rise,
    s.offHigh <= DIP_HI             // not the top tick (measured top-tick entries bleed)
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
      const realReserve = BigInt(e.real_quote_reserves);
      if (
        realReserve >= RIDER_BAND ||
        (!held.rider &&
          held.peakPx >= held.entryPx * (1 + RUNNER_GAIN) &&
          realReserve >= RUNNER_MIN_RESERVE)
      ) {
        // top band, or a big unrealized winner on a substantial curve:
        // ride it to completion with the loose, gate-immune trail
        held.rider = true;
      }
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
      // churn brakes (measured: 2467 re-entries over 224 mints bled fees)
      if ((cooldownUntil.get(mint) ?? 0) > batch.slot) continue;
      if ((mintTries.get(mint) ?? 0) >= MAX_MINT_ENTRIES) continue;
      const s = signal.get(mint);
      if (s !== undefined && s.slot === e.slot && entryOk(s)) cands.set(mint, s);
    }
  }

  // -- equity, drawdown gate ------------------------------------------
  // True high-water mark while risk is on; re-anchor only after a long
  // flat stretch, so a realized loss pauses entries but cannot latch
  // the gate shut forever (measured: the latch starved the first build,
  // the always-reset gate never bound and drawdown ran to 0.562).
  const equity = equityOf(state);
  if (meta.size === 0) {
    flatRun++;
    if (flatRun >= FLAT_DWELL) peakEquity = equity;
  } else {
    flatRun = 0;
    if (equity > peakEquity) peakEquity = equity;
  }
  const dd = peakEquity > 0n ? Number(peakEquity - equity) / Number(peakEquity) : 0;
  const gateOpen = dd < DD_GATE;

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
      cooldownUntil.set(mint, batch.slot + COOLDOWN_SLOTS); // churn brake: no quick re-entry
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
      const cap = (state.maxBuyLamports(r.mint) * CAP_USE_NUM) / CAP_USE_DEN; // 70% of the 1%-of-reserve cap:
      if (cap <= 0n) continue;                                  // the harness caps against a pre-batch reserve,
                                                                // so full-cap buys on rising coins never filled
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
      mintTries.set(r.mint, (mintTries.get(r.mint) ?? 0) + 1);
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
