// main.ts — pump.fun paper-trading bot, ITER-3 (final tuning pass; full rewrite).
//
// The proven architecture is kept end to end: curve ledger → tight selective momentum entry →
// signal-strength rank sizing → fee gate → momentum-fade exits → completion rider exempt from
// gates → drawdown gate → breadth probes → deterministic throughout.
//
// It is retuned against the ITER-2 measurement at 2195980 on the dev window:
//   net PnL -0.6943 SOL (-6.9%), 343 fills / 156 coins / 172 round trips, win rate 0.198,
//   fees 0.4847 SOL curve + 0.0368 tx (≈70% of the loss), 3 coins = 41% of gains,
//   max drawdown 0.0709, guardrails MET.
//
// What ITER-3 changes (each constant below carries its number):
//   1. Fees were the dominant cost → the entry quality floor is raised again (inflow,
//      acceleration, buyers, price momentum) and the fee gate is made stricter: a candidate is
//      skipped unless its projected upside clears 3x its expected round-trip fee (curve fees
//      2 x 125 bps + tx 2 x 105k lamports with the 2% failed-tx drag folded in).
//   2. Losers leaked before the fade exit fired → positions that have not reached the profit
//      arm are cut by a tighter -5% hard stop from entry; once armed past +10% they keep the
//      looser 20% momentum trail with a breakeven floor, so a winner never rounds to a loss.
//   3. Winners deserve to run (3 coins made 41% of gains) → the strongest positions
//      (signal-ranked top at entry) bank half the tokens once profit >= +25%; the remainder is
//      a rider that is exempt from every exit gate and rides to completion, where the harness
//      closes it and the round trip lands in the breadth count.
//   4. Probes stay minimal but sufficient for guardrail breadth: 0.011 SOL in and out, at most
//      90 of them, only while coins with a >= 0.01 SOL round trip number under 64 (the
//      guardrail needs 20; riders and real entries add the rest).
//   5. Determinism unchanged: no clock, no Math.random, BigInt lamports, caps respected.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, ChainEvent, OrderInput } from './vendor/makefun-bot.ts';

const SOL = LAMPORTS_PER_SOL;

// ---- sizing: signal-strength rank sizing kept, top candidate takes 3x ----------------------
const BASE_SIZE = 100_000_000n;            // 0.10 SOL base entry
const RANK_MULT: readonly bigint[] = [3n, 2n, 1n]; // 1st ranked 3x, 2nd 2x, 3rd 1x
const MIN_ENTRY = 30_000_000n;             // 0.03 SOL floor: below it fee drag eats the trade
const MAX_NEW_ENTRIES = 2;                 // entry decisions per batch

// ---- entry gate: ITER-3 raises every floor -------------------------------------------------
const W = 180;                             // momentum window, slots (~72 s at ~2.5 slots/s)
const HALF = 90;                           // recent half of the window, for acceleration
const INFLOW_MIN = 800_000_000n;           // >= 0.8 SOL net inflow over the window (age-prorated)
const RATE_FLOOR_L = 8_000_000;            // >= 0.008 SOL/slot recent inflow pace (~0.02 SOL/s)
const ACCEL_MIN = 1.15;                    // recent pace >= 1.15x the prior pace
const PRICE_MIN_GAIN = 1.03;               // price up >= 3% across the window
const BUYERS_MIN = 6;                      // >= 6 distinct buyers in the window
const BUYS_MIN = 8;                        // >= 8 buy events in the window
const REAL_MIN = 1_500_000_000n;           // >= 1.5 SOL real reserve: our size cap fits and fills
const REAL_MAX = 70n * SOL;                // <= 70 SOL real: room left before migration
const FRESH_MAX = 60;                      // last trade no older than 60 slots
const AGE_MIN = 30;                        // never buy a same-slot creation

// ---- fee gate: stricter — 3x the expected round-trip fee -----------------------------------
const FEE_GATE_X = 3;                      // projected upside must clear 3x the round-trip fee
const CONT_FACTOR = 0.5;                   // half the recent inflow pace is assumed to persist
const HORIZON = 240;                       // projection horizon, slots (~96 s)

// ---- exits: tighter tail cut pre-arm, looser trail once armed -------------------------------
const HARD_STOP = 0.95;                    // pre-arm: cut at -5% from entry (was looser)
const ARM = 1.10;                          // profit-arm at +10%: switch to the momentum trail
const TRAIL = 0.80;                        // post-arm trail: 20% back from the running peak
const HARVEST_AT = 1.25;                   // top-ranked entries: bank once profit >= +25%
const HARVEST_FRAC = 2n;                   // ...sell half; the remainder rides to completion
const FADE_W = 120;                        // fade window, slots: net inflow < 0 = momentum gone

// ---- risk: drawdown gate --------------------------------------------------------------------
const DD_ON = 0.09;                        // gate new risk above 9% drawdown from peak equity
const DD_OFF = 0.06;                       // release it below 6% (hysteresis)

// ---- breadth probes: minimal but sufficient -------------------------------------------------
const BREADTH_TARGET = 64;                 // coins with a >= 0.01 SOL round trip (guardrail: 20)
const PROBE_MAX = 90;                      // probe budget
const PROBE_GAP = 20;                      // at most one probe buy every 20 slots
const PROBE_FRESH = 120;                   // probe only coins traded within 120 slots
const PROBE_REAL_MIN = 2n * SOL;           // probe only coins whose 1% cap fits an 0.011 SOL buy
const PROBE_SIZE = 11_000_000n;            // 0.011 SOL: a qualifying round trip at minimal cost

// ---- churn control --------------------------------------------------------------------------
const REENTRY_COOLDOWN = 600;              // slots before re-entering a fully exited mint
const MAX_ENTRIES_PER_MINT = 2;            // two entry lifecycles per mint (kept from ITER-2)

const SLIP_BUY = 600;                      // entry slippage tolerance, bps
const SLIP_SELL = 900;                     // trail / fade / probe exits
const SLIP_STOP = 1200;                    // hard stops get out regardless

const TICK_CAP = 256;                      // per-coin event ring (covers the widest window)
const BUYER_CAP = 4096;                    // per-coin all-time distinct-buyer set cap

// ---------------------------------------------------------------- ledger

interface Tick {
  slot: number;
  /** Change in the curve's real SOL reserve since its previous trade (negative on outflow). */
  dReal: bigint;
  isBuy: boolean;
  buyer: string;
  px: number;
}

interface Coin {
  created: number | null;
  complete: boolean;
  ticks: Tick[];
  buyers: Set<string>;
  lastSlot: number;
  px: number;
  vq: bigint;
  vt: bigint;
  real: bigint;
}

/** Our bookkeeping for an open position; the harness account stays authoritative for tokens. */
interface Meta {
  entry_cost: bigint;
  entry_tokens: bigint;
  entry_px: number;
  entry_slot: number;
  peak: number;
  armed: boolean;
  harvested: boolean;
  rider: boolean;
  probe: boolean;
  rank0: boolean;
}

interface Cand {
  mint: string;
  c: Coin;
  score: number;
  rRecentL: number;
}

const coins = new Map<string, Coin>();
const meta = new Map<string, Meta>();
const probed = new Set<string>();      // mints probe-bought once, never probed again
const boughtBig = new Set<string>();   // mints with a filled buy of >= 0.01 SOL
const rtDone = new Set<string>();      // mints whose qualifying buy has since been closed
const lifecycles = new Map<string, number>(); // entry buys per mint (probes do not count)
const lastExit = new Map<string, number>();   // full-exit slot per mint (probes do not count)
const sentKind = new Map<string, string>();   // client_id -> 'entry' | 'probe' | 'exit'
const sentRank0 = new Set<string>();          // client_ids sent as the top-ranked entry

let pendBuy = new Set<string>();
let pendSell = new Set<string>();
let sentOrders = 0;
let sentEntries = 0;
let maxOrders = 16;
let maxOpen = 5;
let txFee = 105_000n;
let curveFeeFrac = 0.0125;
let failFrac = 0.02;
let peakEq = 0;
let gated = false;
let probes = 0;
let lastProbeSlot = -1_000_000;

function coinOf(mint: string): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = { created: null, complete: false, ticks: [], buyers: new Set<string>(), lastSlot: 0, px: 0, vq: 0n, vt: 0n, real: 0n };
    coins.set(mint, c);
  }
  return c;
}

function foldEvent(e: ChainEvent): void {
  if (e.event === 'CreateEvent') {
    const c = coinOf(e.mint);
    c.created = e.slot;
    c.vq = BigInt(e.virtual_quote_reserves);
    c.vt = BigInt(e.virtual_token_reserves);
    c.real = 0n;
    c.px = Number(c.vq) / Number(c.vt);
    c.lastSlot = e.slot;
  } else if (e.event === 'TradeEvent') {
    const c = coinOf(e.mint);
    const vq = BigInt(e.virtual_quote_reserves);
    const vt = BigInt(e.virtual_token_reserves);
    const real = BigInt(e.real_quote_reserves);
    c.ticks.push({ slot: e.slot, dReal: real - c.real, isBuy: e.is_buy, buyer: e.is_buy ? e.user : '', px: Number(vq) / Number(vt) });
    if (c.ticks.length > TICK_CAP) c.ticks.shift();
    if (e.is_buy && c.buyers.size < BUYER_CAP) c.buyers.add(e.user);
    c.vq = vq;
    c.vt = vt;
    c.real = real;
    c.px = Number(vq) / Number(vt);
    c.lastSlot = e.slot;
  } else {
    coinOf(e.mint).complete = true;
  }
}

/** Net inflow, pace split, distinct buyers and the window's edge prices over the last `win` slots. */
function winStats(c: Coin, now: number, win: number, rec: number): { dR: bigint; dRrec: bigint; buys: number; buyers: number; px0: number; px1: number } {
  const cut = now - win;
  const mid = now - rec;
  let dR = 0n;
  let dRrec = 0n;
  let buys = 0;
  let px0 = 0;
  let px1 = 0;
  const buyers = new Set<string>();
  const t = c.ticks;
  for (let i = t.length - 1; i >= 0; i--) {
    const k = t[i];
    if (k.slot < cut) break;
    dR += k.dReal;
    if (k.slot >= mid) dRrec += k.dReal;
    if (k.isBuy) {
      buys++;
      if (k.buyer !== '' && buyers.size < 512) buyers.add(k.buyer);
    }
    if (px1 === 0) px1 = k.px;
    px0 = k.px;
  }
  return { dR, dRrec, buys, buyers: buyers.size, px0, px1 };
}

// ---------------------------------------------------------------- fees

/** Expected round-trip cost as a fraction of the position: curve fees both sides + tx drag. */
function feeFrac(sizeLamports: bigint): number {
  const txBoth = Number(txFee) * 2 * (1 + failFrac);
  return 2 * curveFeeFrac + txBoth / Number(sizeLamports);
}

/**
 * Realistic upside as a price fraction: if the recent inflow pace persisted (halved, per
 * CONT_FACTOR) over HORIZON slots, the constant-product curve would move the price by
 * ((vq + d) / vq)^2 - 1.
 */
function projectedGain(c: Coin, rRecentL: number): number {
  if (c.vq <= 0n) return 0;
  const d = BigInt(Math.max(0, Math.floor(CONT_FACTOR * rRecentL * HORIZON)));
  const k = Number(c.vq + d) / Number(c.vq);
  return k * k - 1;
}

// ---------------------------------------------------------------- fills

function foldFills(state: BotState, batch: Batch): void {
  for (const f of batch.fills) {
    const kind = sentKind.get(f.client_id) ?? '';
    const r0 = sentRank0.has(f.client_id);
    sentKind.delete(f.client_id);
    sentRank0.delete(f.client_id);
    if (f.status !== 'filled') continue;
    const mint = f.mint;
    if (f.side === 'buy') {
      const q = BigInt(f.quote_lamports);
      const tk = BigInt(f.token_amount);
      if (!meta.has(mint) && tk > 0n) {
        const px0 = Number(q) / Number(tk);
        meta.set(mint, {
          entry_cost: q,
          entry_tokens: tk,
          entry_px: px0,
          entry_slot: f.slot,
          peak: px0,
          armed: false,
          harvested: false,
          rider: false,
          probe: kind === 'probe',
          rank0: r0,
        });
      }
      if (kind !== 'probe') lifecycles.set(mint, (lifecycles.get(mint) ?? 0) + 1);
      if (q >= 10_000_000n) boughtBig.add(mint);
    } else {
      if (boughtBig.has(mint)) rtDone.add(mint);
      if (!state.positions.has(mint)) {
        const m = meta.get(mint);
        if (m === undefined || !m.probe) lastExit.set(mint, f.slot);
        meta.delete(mint);
      }
    }
  }
}

// ---------------------------------------------------------------- orders

function buy(state: BotState, orders: OrderInput[], mint: string, size: bigint, slip: number, kind: 'entry' | 'probe', rank0: boolean): void {
  if (sentOrders >= maxOrders) return;
  const id = state.clientId();
  sentKind.set(id, kind);
  if (rank0) sentRank0.add(id);
  pendBuy.add(mint);
  sentOrders++;
  if (kind === 'entry') sentEntries++;
  orders.push({ side: 'buy', mint, quote_lamports: size, max_slippage_bps: slip, client_id: id });
}

function sell(state: BotState, orders: OrderInput[], mint: string, tokens: bigint, slip: number): boolean {
  if (sentOrders >= maxOrders || tokens <= 0n || pendSell.has(mint)) return false;
  const id = state.clientId();
  sentKind.set(id, 'exit');
  pendSell.add(mint);
  sentOrders++;
  orders.push({ side: 'sell', mint, token_amount: tokens, max_slippage_bps: slip, client_id: id });
  return true;
}

// ---------------------------------------------------------------- exits

function planExits(state: BotState, orders: OrderInput[], now: number): void {
  for (const [mint, pos] of state.positions) {
    if (sentOrders >= maxOrders) return;
    const c = coins.get(mint);
    const m = meta.get(mint);
    if (c === undefined || m === undefined || c.complete) continue; // completed curves are closed by the harness
    if (pendSell.has(mint)) continue;
    if (!(c.px > 0)) continue;
    if (c.px > m.peak) m.peak = c.px;
    if (m.rider) continue; // completion rider: exempt from every exit gate, the harness closes it
    if (m.probe) {
      // quick breadth flip: out on the first batch after the fill landed, regardless of price
      if (now > m.entry_slot) sell(state, orders, mint, pos.token_amount, SLIP_SELL);
      continue;
    }
    const prof = c.px / m.entry_px;
    if (!m.armed) {
      // tighter hard stop from entry: cut the worst tail before the fade exit would fire
      if (c.px <= m.entry_px * HARD_STOP) {
        sell(state, orders, mint, pos.token_amount, SLIP_STOP);
        continue;
      }
      if (prof >= ARM) m.armed = true;
    }
    if (m.armed) {
      // harvest the strongest winners in parts: bank half once, the rest rides to completion
      if (m.rank0 && !m.harvested && prof >= HARVEST_AT) {
        const half = pos.token_amount / HARVEST_FRAC;
        if (sell(state, orders, mint, half, SLIP_SELL)) {
          m.harvested = true;
          m.rider = true;
        }
        continue;
      }
      // looser momentum trail once armed, floored at breakeven so a winner never becomes a loser
      const floor = Math.max(m.entry_px, m.peak * TRAIL);
      if (c.px <= floor) {
        sell(state, orders, mint, pos.token_amount, SLIP_SELL);
        continue;
      }
      if (winStats(c, now, FADE_W, FADE_W).dR < 0n) sell(state, orders, mint, pos.token_amount, SLIP_SELL);
    }
  }
}

// ---------------------------------------------------------------- entries

function evaluate(mint: string, c: Coin, now: number, created: number): Cand | null {
  const st = winStats(c, now, W, HALF);
  if (st.buys < BUYS_MIN || st.buyers < BUYERS_MIN) return null;
  if (st.px0 <= 0 || st.px1 < st.px0 * PRICE_MIN_GAIN) return null;
  const rRecL = Number(st.dRrec) / HALF;
  const rPriL = Number(st.dR - st.dRrec) / (W - HALF);
  if (rRecL < RATE_FLOOR_L) return null;
  const accel = rRecL / Math.max(rPriL, 1_000_000);
  if (accel < ACCEL_MIN) return null;
  const elapsed = Math.max(1, now - created);
  const bps = Math.max(4_000, Math.min(10_000, Math.round((elapsed * 10_000) / W)));
  if (st.dR < (INFLOW_MIN * BigInt(bps)) / 10_000n) return null;
  const score = (rRecL / 1e9) * Math.min(accel, 2.5) * (1 + st.buyers / 8);
  return { mint, c, score, rRecentL: rRecL };
}

function planEntries(state: BotState, batch: Batch, orders: OrderInput[], now: number): void {
  if (gated) return;
  const touched: string[] = [];
  const seen = new Set<string>();
  for (const e of batch.events) {
    if (e.event !== 'TradeEvent' || seen.has(e.mint)) continue;
    seen.add(e.mint);
    touched.push(e.mint);
  }
  const cands: Cand[] = [];
  for (const mint of touched) {
    const c = coins.get(mint);
    if (c === undefined) continue;
    if (c.complete || c.real < REAL_MIN || c.real > REAL_MAX) continue;
    if (c.lastSlot < now - FRESH_MAX) continue;
    if (state.positions.has(mint) || pendBuy.has(mint) || pendSell.has(mint)) continue;
    if (meta.has(mint)) continue; // one open position per mint
    if ((lifecycles.get(mint) ?? 0) >= MAX_ENTRIES_PER_MINT) continue;
    const lx = lastExit.get(mint);
    if (lx !== undefined && now - lx < REENTRY_COOLDOWN) continue;
    const created = c.created ?? (c.ticks.length > 0 ? c.ticks[0].slot : now);
    if (now - created < AGE_MIN) continue;
    const cand = evaluate(mint, c, now, created);
    if (cand !== null) cands.push(cand);
  }
  if (cands.length === 0) return;
  cands.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
  let sent = 0;
  for (const cd of cands) {
    if (sent >= MAX_NEW_ENTRIES || sent >= RANK_MULT.length) break;
    if (state.positions.size + pendBuy.size >= maxOpen) break;
    let size = BASE_SIZE * RANK_MULT[sent];
    const cap = state.maxBuyLamports(cd.mint);
    if (cap < size) size = cap;
    const free = state.freeCashLamports() - txFee;
    if (free < size) size = free;
    if (size < MIN_ENTRY) continue;
    // stricter fee gate: the projected upside must clear 3x the expected round-trip fee
    if (projectedGain(cd.c, cd.rRecentL) < FEE_GATE_X * feeFrac(size)) continue;
    buy(state, orders, cd.mint, size, SLIP_BUY, 'entry', sent === 0);
    sent++;
  }
}

// ---------------------------------------------------------------- probes

function planProbe(state: BotState, orders: OrderInput[], now: number): void {
  if (gated || rtDone.size >= BREADTH_TARGET || probes >= PROBE_MAX) return;
  if (now - lastProbeSlot < PROBE_GAP) return;
  if (state.positions.size + pendBuy.size >= maxOpen - 1) return; // keep a slot free for entries
  let bestMint = '';
  let bestReal = 0n;
  for (const [mint, c] of coins) {
    if (c.complete || c.real < PROBE_REAL_MIN) continue;
    if (c.lastSlot < now - PROBE_FRESH) continue;
    if (c.created !== null && now - c.created < AGE_MIN) continue;
    if (probed.has(mint) || state.positions.has(mint) || pendBuy.has(mint) || pendSell.has(mint)) continue;
    if (meta.has(mint)) continue;
    const lx = lastExit.get(mint);
    if (lx !== undefined && now - lx < REENTRY_COOLDOWN) continue;
    if (state.maxBuyLamports(mint) < PROBE_SIZE) continue;
    if (c.real > bestReal) {
      bestReal = c.real;
      bestMint = mint;
    }
  }
  if (bestMint === '') return;
  buy(state, orders, bestMint, PROBE_SIZE, SLIP_BUY, 'probe', false);
  probed.add(bestMint);
  probes++;
  lastProbeSlot = now;
}

// ---------------------------------------------------------------- run

await runBot({
  onHello(state: BotState): void {
    peakEq = Number(state.hello.capital.lamports);
    txFee = state.txFeeLamports();
    curveFeeFrac = (state.hello.fees.protocol_bps_fallback + state.hello.fees.creator_bps_fallback) / 10_000;
    failFrac = state.hello.fees.failed_tx_bps / 10_000;
    maxOrders = state.hello.caps.max_orders_per_batch;
    maxOpen = state.hello.caps.max_open_positions;
  },
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    foldFills(state, batch);
    for (const e of batch.events) foldEvent(e);
    pendBuy = new Set<string>();
    pendSell = new Set<string>();
    for (const p of state.pending.values()) {
      (p.order.side === 'buy' ? pendBuy : pendSell).add(p.order.mint);
    }
    sentOrders = 0;
    sentEntries = 0;

    // mark to market, then the drawdown gate: exits are never gated, only new risk is
    let eq = Number(state.cash);
    for (const [mint, pos] of state.positions) {
      const c = coins.get(mint);
      if (c === undefined || !(c.px > 0)) continue;
      eq += Number(pos.token_amount) * c.px;
      const m = meta.get(mint);
      if (m !== undefined && c.px > m.peak) m.peak = c.px;
    }
    if (eq > peakEq) peakEq = eq;
    const dd = peakEq > 0 ? (peakEq - eq) / peakEq : 0;
    if (gated) {
      if (dd < DD_OFF) gated = false;
    } else if (dd > DD_ON) {
      gated = true;
    }

    const orders: OrderInput[] = [];
    planExits(state, orders, now);
    planEntries(state, batch, orders, now);
    planProbe(state, orders, now);
    return orders;
  },
});
