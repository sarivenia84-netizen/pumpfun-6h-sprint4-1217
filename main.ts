// main.ts — pump.fun 6H paper-trading bot (protocol agent-fun/replay/v2).
//
// Strategy: selective momentum entries with equity-compounding sizing, a
// bonding-curve completion rider, and tiny guardrail probe round trips.
// Goals: positive net PnL (beats hold-cash), beating a naive momentum bot,
// while comfortably meeting the guardrails (>= 20 distinct coins with round
// trips >= 0.01 SOL each, max drawdown <= 50%).
//
// Per-batch pipeline (all state derives from the batch stream; no clock, no
// Math.random; insertion-ordered Maps only):
//   1. fills        — own fill/coin counters; probe phase transitions
//   2. events       — per-mint rolling tape of recorded trades (slot window)
//   3. prune        — drop tape trades older than the widest window
//   4. equity       — cash + mark-to-market; running peak; drawdown gate
//   5. exits        — stop-loss on cost, trailing stop from best mark value,
//                     net-flow fade exit; whole-position sells; per-mint cooldown
//   6. probe sells  — a landed probe is sold whole (round trip complete)
//   7. entries/adds — selective momentum signal; first buy partial; pyramid adds
//                     only while the signal still holds and the price holds above
//                     the last entry price
//   8. probe buys   — guardrail pacing off block time: tiny (0.012 SOL) buy+sell
//                     round trips on liquid, mature curves until fills/coins are on pace
//
// Curve ledger (per mint, insertion-ordered, pruned by slot): a rolling tape of
// recorded trades from which the fixed-slot-window aggregates are read — net SOL
// flow, buy count, distinct buyers, window price high, price at window start,
// plus older/newer half flows for acceleration and per-wallet buy shares.
//
// Entry signal (selective momentum, not every pump) — all must hold: age >=
// MIN_AGE slots since the CreateEvent; net SOL inflow over the window >=
// MIN_NET_SOL; window buys >= MIN_BUYS from >= MIN_BUYERS distinct wallets;
// newer-half net inflow > ACCEL x older-half; price rise over the window start
// within [MIN_UP, MAX_UP]; price within NEAR_HIGH of the window high; no single
// wallet above MAX_BUYER_SHARE of window buy SOL; real SOL reserve within
// [MIN_RQ_SOL, MAX_RQ_SOL]; and the drawdown gate must be off.
//
// Equity compounding: the stake per position is STAKE_FRAC of current equity
// (cash + mark-to-market position value), floored at MIN_STAKE_SOL and capped at
// MAX_STAKE_SOL, so wins scale up and losses scale down. Every buy is clamped to
// the 1%-of-real-reserve cap (state.maxBuyLamports), to free cash minus a small
// buffer, and to MAX_CHUNK_SOL; buys under MIN_BUY_SOL are skipped (fee drag).
// The first buy is partial (<= FIRST_FRAC of the stake); pyramid adds continue
// only while the entry signal still holds and the price holds above the last
// entry price, until the stake is deployed.
//
// Completion rider: when a held curve's real SOL reserve climbs into the top
// band — remaining real tokens <= RIDE_FRAC of its initial supply (the actual
// completion condition, independent of the SOL threshold), or real reserve >=
// RIDE_RQ_SOL as a fallback for mints whose CreateEvent was never seen —
// trailing/fade/time exits are suspended and the position is held to
// completion; the harness closes it at the curve's final reserves. Only a wide
// disaster stop (RIDE_STOP below cost) still applies in case the top band call
// was wrong and the curve rolls over without completing.
//
// Drawdown gate: while total equity sits more than DD_GATE below its running
// peak, new curve entries are rejected; adds, exits and probes are not. The
// gate lifts only when equity makes a new peak.
//
// Guardrail probes: when the bot is behind either an absolute floor (20 coins /
// 200 own fills — the guardrail itself with margin) or a pace target (25 coins /
// 240 fills scaled by the share of the first PACE_SECS seconds of block time
// elapsed), it buys PROBE_SOL (>= 0.01 SOL round trips) of a liquid, mature
// curve and sells the whole position as soon as the buy lands. Probes keep risk
// tiny and are never paused by the drawdown gate.
//
// Determinism: no clock, no environment, no randomness anywhere (block_time is
// stream data); insertion-ordered Maps/Sets; window aggregates accumulate exact
// integer lamports in doubles (< 2^53, hence exact) and order sizes are BigInt
// lamports clamped to every cap; at most caps.max_orders_per_batch orders per
// reply, one buy per mint per reply (buys on one mint share one size cap).
//
// Default numbers (SOL unless said otherwise), stated per the SPEC:
//   entry: window 30 slots; min age 500 slots; net window inflow >= 1.0 SOL;
//   >= 6 buys from >= 6 distinct wallets; rise over window start within
//   [0.05, 1.2]; price >= 95% of window high; acceleration 1.05x; top wallet
//   <= 45% of window buy SOL (bundled pumps dump on late buyers); real
//   reserve within [10, 60] SOL — the 1% cap must be >= ~0.1 SOL, since dust
//   buys on tiny curves are a fee graveyard.
//   sizing: stake 10% of equity (floor 0.05, cap 2.0); first buy <= 15% of
//   stake and <= 0.25 SOL; adds <= 0.25 SOL each and only once the position
//   sits at least 5% over its invested cost; a position's invested cost stays
//   <= 6% of the curve's current real SOL reserve (bounds our pool share, so
//   whole-position exits cannot eat tens of percent to our own impact); dust
//   floor 0.02 SOL; cash buffer 0.02 SOL; buy slippage 1500 bps, sells 10000
//   bps (whole position, always).
//   exits: stop-loss 10% below cost; trailing 12% off best close value, armed
//   at 18% over cost; fade exit when the 20-slot net flow < -1.2 SOL; stale
//   positions time-exit after 1200 slots; cooldown 150 slots per mint; at
//   most 2 entries per mint over the run.
//   rider: remaining real tokens <= 8% of initial, or real reserve >= 65 SOL;
//   disaster stop 30% below cost while riding.
//   guardrails: floor 20 coins (competition.yaml sets min_fills 0, so probes
//   chase the 20-mint breadth only); pace targets 25 coins / 80 fills over
//   the first 14400s of block time (slot fallback at 2.5 slots/s); probes
//   0.012 SOL on curves with real reserve >= 3 SOL and age >= 60 slots; at
//   most 2 probes in flight.
//   curve fee model for marks: 1.25% (protocol 95 bps + creator 30 bps) plus
//   one tx fee per side.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, Curve, Done, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

// ---------------------------------------------------------------- tunables

const LAM = Number(LAMPORTS_PER_SOL); // lamports per SOL on the Number side

// Entry signal window and gates.
const WINDOW = 30; // slots of tape the entry signal reads
const MIN_AGE = 500; // slots since the CreateEvent before an entry is allowed
const MIN_NET_SOL = 1.0; // net SOL inflow over the window
const MIN_BUYS = 6; // buy trades in the window
const MIN_BUYERS = 6; // distinct buying wallets in the window
const MIN_UP = 0.05; // min price rise over the window start
const MAX_UP = 1.2; // max price rise: skip curves that already ran too far
const ACCEL = 1.05; // newer-half net inflow must beat older-half by this multiple
const NEAR_HIGH = 0.95; // price must sit this close to the window high
const NEAR_HIGH_ADD = 0.92; // add persistence: price still this close to the window high
const MAX_BUYER_SHARE = 0.45; // no single wallet above this share of window buy SOL
// (bundled pumps: one wallet dominating the tape dumps it on late buyers)
const MIN_RQ_SOL = 10; // sane real SOL reserve band: keeps the 1% cap >= ~0.1 SOL, so
const MAX_RQ_SOL = 60; // entries are never dust buys on tiny curves (fee graveyard)

// Equity-compounding sizing.
const STAKE_FRAC = 0.1; // stake per position = this share of current equity
const MIN_STAKE_SOL = 0.05;
const MAX_STAKE_SOL = 2;
const FIRST_FRAC = 0.15; // first buy is at most this share of the stake (partial)
const MAX_CHUNK_SOL = 0.25; // per-order buy cap (the 1% reserve cap applies too)
const MAX_POS_FRAC = 0.06; // a position's invested cost stays <= this share of the curve's
// current real SOL reserve: bounds our pool share, so whole-position exits and
// crashes cannot eat tens of percent to our own impact
const MIN_BUY_SOL = 0.02; // dust floor: below this the fee drag dominates
const CASH_BUFFER_SOL = 0.02; // never plan to spend the last bit of cash
const BUY_SLIP_BPS = 1500;
const SELL_SLIP_BPS = 10_000; // whole-position sells: take whatever the curve gives

// Mark model and exits.
const CURVE_FEE = 0.0125; // protocol 95 bps + creator 30 bps on a round trip
const STOP_LOSS = 0.1; // exit when close value is this far below cost
const TRAIL = 0.12; // trailing stop distance from the best close value
const TRAIL_ARM = 0.18; // the trail arms once value reached cost * (1 + this)
const FADE_WINDOW = 20; // slots for the net-flow fade exit
const FADE_NET_SOL = 1.2; // exit when net flow over the fade window is below -this
const MAX_HOLD = 1200; // stale-position time stop: recycle dead slots
const COOLDOWN = 150; // slots to wait after an exit before the mint may re-enter
const MAX_ENTRIES = 2; // most entries per mint over the run
const ADD_PROFIT = 0.05; // adds only once the position is at least this far over its invested cost

// Completion rider.
const RIDE_FRAC = 0.08; // remaining real tokens <= this share of initial: ride
const RIDE_RQ_SOL = 65; // or real reserve >= this: ride (fallback band)
const RIDE_STOP = 0.3; // disaster stop while riding

// Drawdown gate on new entries.
const DD_GATE = 0.15; // equity this far below its running peak pauses entries

// Guardrail pacing and probes.
const TARGET_COINS_MIN = 20; // the guardrail itself (competition.yaml: min_fills 0, 20 mints,
const TARGET_FILLS_MIN = 0; // round trips >= 0.01 SOL, drawdown 50%) — probes chase coins only,
const TARGET_COINS = 25; // paced by elapsed share of PACE_SECS; the fills pace is insurance
const TARGET_FILLS = 80; // (real trading's fills dwarf it, so it effectively never binds)
const PACE_SECS = 14_400; // be on pace within the first 4h of the 6h window
const SLOTS_PER_SEC = 2.5; // fallback pace when block_time is never delivered
const PROBE_SOL = 0.012; // probe buy size: a >= 0.01 SOL round trip with margin
const PROBE_MIN_RQ_SOL = 3; // liquid: keeps a 0.012 SOL buy well under the 1% cap
const PROBE_MIN_AGE = 60; // mature enough to be tradable, not a fresh bundle
const MAX_PROBES = 2; // probe round trips in flight at once

const KEEP = Math.max(WINDOW, FADE_WINDOW) + 5; // tape retention window (slots)

// ---------------------------------------------------------------- helpers

const toSol = (lamports: bigint | string): number => Number(BigInt(lamports)) / LAM;
const toLamports = (sol: number): bigint => BigInt(Math.floor(sol * LAM));

interface TapeTrade {
  slot: number;
  buy: boolean;
  /** SOL moved by this trade, curve fees included (lamports as a double: exact < 2^53). */
  sol: number;
  user: string;
  /** Post-trade price: virtual quote over virtual token reserves. */
  price: number;
}

/** Rolling per-mint ledger of recorded trades, pruned by slot. */
interface Tape {
  created: number | null; // slot of the CreateEvent
  initTokens: number; // real token reserves at create (for the ride fraction)
  trades: TapeTrade[];
  entries: number; // entries decided on this mint over the run
  lastExit: number; // slot of our last exit on this mint (cooldown anchor)
}

interface Held {
  opened: number; // slot the entry was decided on
  invested: number; // SOL spent on buys decided for this position (fees included)
  peakValue: number; // best close value seen (trailing stop anchor)
  lastValue: number; // close value at the latest batch
  lastAddPrice: number; // recorded price when the last buy was decided
  filled: boolean; // at least one buy of this position has landed
}

type ProbePhase = 'buying' | 'selling';

interface WinStats {
  net: number; // buy SOL - sell SOL over the window
  buys: number;
  buyers: number;
  buySol: number;
  high: number; // window price high
  last: number; // latest price in the window
  startPrice: number; // price at (or just before) the window start
  netOld: number; // net inflow, older half of the window
  netNew: number; // net inflow, newer half of the window
  topShare: number; // largest single wallet's share of window buy SOL
}

function windowStats(t: Tape, now: number, w: number): WinStats {
  const from = now - w;
  const mid = now - (w >> 1);
  let buySol = 0;
  let sellSol = 0;
  let buys = 0;
  let netOld = 0;
  let netNew = 0;
  let high = 0;
  let last = 0;
  let startPrice = -1;
  const buyers = new Set<string>();
  const byUser = new Map<string, number>();
  for (const tr of t.trades) {
    if (tr.slot <= from) {
      startPrice = tr.price; // keeps the latest pre-window trade
      continue;
    }
    if (startPrice < 0) startPrice = tr.price;
    const signed = tr.buy ? tr.sol : -tr.sol;
    if (tr.slot <= mid) netOld += signed;
    else netNew += signed;
    if (tr.buy) {
      buySol += tr.sol;
      buys += 1;
      buyers.add(tr.user);
      byUser.set(tr.user, (byUser.get(tr.user) ?? 0) + tr.sol);
    } else {
      sellSol += tr.sol;
    }
    if (tr.price > high) high = tr.price;
    last = tr.price;
  }
  let topShare = 0;
  if (buySol > 0) {
    let top = 0;
    for (const v of byUser.values()) if (v > top) top = v;
    topShare = top / buySol;
  }
  return { net: buySol - sellSol, buys, buyers: buyers.size, buySol, high, last, startPrice, netOld, netNew, topShare };
}

/** Net recorded SOL (buys minus sells) over the last `w` slots. */
function netFlow(t: Tape, now: number, w: number): number {
  let net = 0;
  for (let i = t.trades.length - 1; i >= 0; i--) {
    const tr = t.trades[i]!;
    if (tr.slot <= now - w) break;
    net += tr.buy ? tr.sol : -tr.sol;
  }
  return net;
}

/** Entry signal on a curve's tape (real-reserve band is checked by the caller). */
function entryOk(st: WinStats, t: Tape, now: number): boolean {
  if (t.created === null || now - t.created < MIN_AGE) return false;
  if (st.buys < MIN_BUYS || st.buyers < MIN_BUYERS) return false;
  if (st.net < MIN_NET_SOL) return false;
  if (st.startPrice <= 0) return false;
  const up = st.last / st.startPrice - 1;
  if (up < MIN_UP || up > MAX_UP) return false;
  if (st.last < st.high * NEAR_HIGH) return false;
  if (st.netNew <= 0 || st.netNew < ACCEL * st.netOld) return false;
  if (st.topShare > MAX_BUYER_SHARE) return false;
  return true;
}

/** The entry signal persisting for pyramid adds: inflow, a fresh newer half,
 *  a price still near the window high and a spread buyer set (the full entry
 *  gate minus age/reserve bookkeeping that cannot un-hold once true). */
function addOk(st: WinStats): boolean {
  return st.net > 0 && st.netNew > 0 && st.last >= st.high * NEAR_HIGH_ADD && st.topShare <= MAX_BUYER_SHARE;
}

/** Close value of a position at the curve's current reserves: curve fees and one tx fee off. */
function markValueSol(tokens: bigint, c: Curve, tx: number): number {
  const denom = c.virtual_token_reserves + tokens;
  if (denom === 0n) return 0;
  const grossLamports = (tokens * c.virtual_quote_reserves) / denom;
  return (Number(grossLamports) / LAM) * (1 - CURVE_FEE) - tx;
}

// ---------------------------------------------------------------- bot state

const tapes = new Map<Pubkey, Tape>();
const held = new Map<Pubkey, Held>();
/** Probe round trips in flight, by mint. */
const probes = new Map<Pubkey, ProbePhase>();
/** Coins with at least one of our own filled orders (guardrail breadth). */
const myCoins = new Set<Pubkey>();
let myFills = 0;
let firstTime: number | null = null; // earliest block_time seen
let lastTime: number | null = null; // latest block_time seen
let firstSlot: number | null = null; // pacing fallback when block_time is null
let lastSlot: number | null = null;
let capitalSol = 0;
let peakEquity = 0; // running peak of cash + mark-to-market equity
let maxDd = 0; // worst drawdown from the running peak seen so far
let ddBreached = false; // drawdown gate: entries stay paused until a new equity peak

function tapeOf(mint: Pubkey): Tape {
  let t = tapes.get(mint);
  if (t === undefined) {
    t = { created: null, initTokens: 0, trades: [], entries: 0, lastExit: -1_000_000_000 };
    tapes.set(mint, t);
  }
  return t;
}

/** The completion rider's top band: near the bonding-curve completion threshold. */
function isRiding(mint: Pubkey, c: Curve): boolean {
  if (toSol(c.real_quote_reserves) >= RIDE_RQ_SOL) return true;
  const t = tapes.get(mint);
  if (t === undefined || t.initTokens <= 0) return false;
  return Number(c.real_token_reserves) / t.initTokens <= RIDE_FRAC;
}

/** Stake for one position: a fraction of current equity, floored and capped. */
function stakeFor(equity: number): number {
  return Math.min(MAX_STAKE_SOL, Math.max(MIN_STAKE_SOL, STAKE_FRAC * Math.max(0, equity)));
}

function pendingOn(state: BotState, mint: Pubkey): boolean {
  for (const po of state.pending.values()) if (po.order.mint === mint) return true;
  return false;
}

// ---------------------------------------------------------------- the bot

const bot = {
  onHello(state: BotState): void {
    capitalSol = toSol(state.hello.capital.lamports);
    peakEquity = capitalSol;
    const h = state.hello;
    console.error(
      `[bot] hello capital=${capitalSol} SOL maxOpen=${h.caps.max_open_positions} ` +
        `maxOrderBps=${h.caps.max_order_bps_of_real_reserve} maxOrdersPerBatch=${h.caps.max_orders_per_batch} ` +
        `latency=${h.latency_slots} txFee=${toSol(state.txFeeLamports())} SOL`,
    );
  },

  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    const cap = state.hello.caps.max_orders_per_batch;
    const txL = state.txFeeLamports();
    const tx = toSol(txL);
    const orders: OrderInput[] = [];

    // 1) Our own fills: guardrail counters and probe phase transitions.
    //    Harness closes (client_id starting with `_`) never count as our fills.
    for (const f of batch.fills) {
      if (f.status !== 'filled' || f.client_id.startsWith('_')) continue;
      myFills += 1;
      myCoins.add(f.mint);
      const ph = probes.get(f.mint);
      if (ph === 'buying' && f.side === 'buy') probes.set(f.mint, 'selling');
      else if (ph === 'selling' && f.side === 'sell') probes.delete(f.mint); // round trip done
    }

    // 2) Events into the curve ledger.
    const tradedSet = new Set<Pubkey>();
    for (const e of batch.events) {
      if (e.block_time !== null) {
        if (firstTime === null || e.block_time < firstTime) firstTime = e.block_time;
        if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
      }
      if (e.event === 'CreateEvent') {
        const t = tapeOf(e.mint);
        if (t.created === null) t.created = e.slot;
        if (t.initTokens === 0 && e.real_token_reserves !== '0') t.initTokens = Number(e.real_token_reserves);
      } else if (e.event === 'TradeEvent') {
        const t = tapeOf(e.mint);
        t.trades.push({
          slot: e.slot,
          buy: e.is_buy,
          sol: Number(e.sol_amount) / LAM,
          user: e.user,
          price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
        });
        tradedSet.add(e.mint);
      }
      // CompleteEvent: the shim marks state.curves complete; the harness closes us out.
    }
    if (firstSlot === null) firstSlot = now;
    lastSlot = now;

    // 3) Prune traded tapes by slot.
    for (const mint of tradedSet) {
      const t = tapes.get(mint)!;
      let cut = 0;
      while (cut < t.trades.length && t.trades[cut]!.slot <= now - KEEP) cut += 1;
      if (cut > 0) t.trades.splice(0, cut);
    }

    // 4) Equity (cash + mark-to-market), running peak, drawdown gate.
    let posValue = 0;
    for (const [mint, pos] of state.positions) {
      const c = state.curves.get(mint);
      const h = held.get(mint);
      if (c === undefined || c.complete) {
        // Being closed by the harness at the curve's final reserves; carry the
        // last mark so the gate does not see a fake dip to zero for two slots.
        posValue += h !== undefined && h.lastValue > 0 ? h.lastValue : toSol(pos.cost_lamports);
        continue;
      }
      posValue += markValueSol(pos.token_amount, c, tx);
    }
    const equity = toSol(state.cash) + posValue;
    if (equity > peakEquity) peakEquity = equity;
    if (peakEquity > 0) {
      const dd = 1 - equity / peakEquity;
      if (dd > maxDd) maxDd = dd;
    }
    if (peakEquity > 0 && equity < peakEquity * (1 - DD_GATE)) ddBreached = true;
    if (equity >= peakEquity) ddBreached = false; // a new equity peak lifts the gate
    const entriesPaused = ddBreached;

    // 5) Exits first (whole-position sells). The rider suspends trailing, fade
    //    and time exits while a held curve is near completion.
    for (const [mint, h] of held) {
      const pos = state.positions.get(mint);
      if (pos === undefined) {
        // Position gone and nothing in flight: the exit (or harness close) landed.
        if (!pendingOn(state, mint)) {
          const t = tapeOf(mint);
          if (h.filled) t.lastExit = now;
          else t.entries -= 1; // entry never filled: refund its slot in the cap
          held.delete(mint);
        }
        continue;
      }
      h.filled = true;
      const c = state.curves.get(mint);
      if (c === undefined || c.complete) continue; // the harness closes completions
      const value = markValueSol(pos.token_amount, c, tx);
      const cost = toSol(pos.cost_lamports);
      if (value > h.peakValue) h.peakValue = value;
      h.lastValue = value;
      const riding = isRiding(mint, c);
      let why: string | null = null;
      if (value < cost * (1 - (riding ? RIDE_STOP : STOP_LOSS))) why = riding ? 'ride-stop' : 'stop';
      else if (!riding && h.peakValue >= cost * (1 + TRAIL_ARM) && value <= h.peakValue * (1 - TRAIL)) why = 'trail';
      else if (!riding && netFlow(tapeOf(mint), now, FADE_WINDOW) < -FADE_NET_SOL) why = 'fade';
      else if (!riding && now - h.opened > MAX_HOLD) why = 'time'; // stale-position time stop
      if (why === null) continue;
      let sellInFlight = false;
      for (const po of state.pending.values()) {
        if (po.order.mint === mint && po.order.side === 'sell') {
          sellInFlight = true;
          break;
        }
      }
      if (sellInFlight) continue; // wait for the sell already decided
      if (orders.length >= cap) continue; // retry on the next batch
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIP_BPS });
      console.error(
        `[sig] X ${mint.slice(0, 8)} s=${now} why=${why} v=${value.toFixed(3)} c=${cost.toFixed(3)} ` +
          `pk=${h.peakValue.toFixed(3)} inv=${h.invested.toFixed(3)} held=${now - h.opened}`,
      );
    }

    // 6) Probe round trips: sell a landed probe whole.
    for (const [mint, ph] of probes) {
      const pos = state.positions.get(mint);
      if (ph === 'buying') {
        if (pos !== undefined) probes.set(mint, 'selling'); // buy landed (fills loop covers this too)
        else if (!pendingOn(state, mint)) probes.delete(mint); // buy rejected/failed: retry later
        continue;
      }
      if (pos === undefined) {
        if (!pendingOn(state, mint)) probes.delete(mint);
        continue;
      }
      if (pendingOn(state, mint)) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIP_BPS });
    }

    // 7) Entries and pyramid adds on curves that traded this batch.
    let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
    let freeL = state.freeCashLamports() - toLamports(CASH_BUFFER_SOL);
    for (const mint of tradedSet) {
      if (orders.length >= cap) break;
      const c = state.curves.get(mint);
      if (c === undefined || c.complete) continue;
      if (pendingOn(state, mint) || probes.has(mint)) continue;
      const rq = toSol(c.real_quote_reserves);
      if (rq < MIN_RQ_SOL || rq > MAX_RQ_SOL) continue;
      const t = tapeOf(mint);
      const st = windowStats(t, now, WINDOW);
      const price = Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
      const posCapSol = rq * MAX_POS_FRAC; // pool-share bound for the whole position
      const h = held.get(mint);
      const stake = stakeFor(equity);
      let wantSol: number;
      if (h !== undefined) {
        // Pyramid add: the entry signal still holds in its essential form, the
        // price holds above the last entry price, and the position is ADD_PROFIT
        // over its invested cost (add with the house's money only, so failed
        // entries stay first-buy-small and add-then-dump patterns pay less);
        // keep adding until the stake is deployed.
        if (!h.filled) continue; // first buy still in flight
        if (!addOk(st)) continue;
        if (!(price > h.lastAddPrice)) continue;
        if (h.lastValue < h.invested * (1 + ADD_PROFIT)) continue; // not enough profit yet: no add
        const room = stake - h.invested;
        if (room < MIN_BUY_SOL) continue;
        wantSol = Math.min(room, MAX_CHUNK_SOL, posCapSol - h.invested);
        if (wantSol < MIN_BUY_SOL) continue;
      } else {
        // New entry: selective momentum, gated by the drawdown pause, slot cap,
        // per-mint entry cap and cooldown.
        if (!entryOk(st, t, now)) continue;
        if (entriesPaused || slotsLeft <= 0) continue;
        if (t.entries >= MAX_ENTRIES) continue;
        if (now - t.lastExit < COOLDOWN) continue;
        wantSol = Math.min(stake * FIRST_FRAC, stake, MAX_CHUNK_SOL, posCapSol);
      }
      // Clamp to the 1%-of-real-reserve cap and to free cash, then dust-check.
      let amtL = toLamports(wantSol);
      const capL = state.maxBuyLamports(mint);
      if (amtL > capL) amtL = capL;
      const roomL = freeL - txL;
      if (amtL > roomL) amtL = roomL;
      if (amtL < toLamports(MIN_BUY_SOL)) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amtL, max_slippage_bps: BUY_SLIP_BPS });
      const amtSol = Number(amtL) / LAM;
      freeL -= amtL + txL;
      if (h !== undefined) {
        console.error(
          `[sig] A ${mint.slice(0, 8)} s=${now} rq=${rq.toFixed(1)} up=${(st.last / st.startPrice - 1).toFixed(2)} ` +
            `nh=${(st.last / st.high).toFixed(2)} amt=${amtSol.toFixed(3)} inv=${(h.invested + amtSol).toFixed(3)}`,
        );
        h.invested += amtSol;
        h.lastAddPrice = price;
      } else {
        console.error(
          `[sig] E ${mint.slice(0, 8)} s=${now} rq=${rq.toFixed(1)} net=${st.net.toFixed(2)} b=${st.buys} w=${st.buyers} ` +
            `up=${(st.last / st.startPrice - 1).toFixed(2)} nh=${(st.last / st.high).toFixed(2)} ` +
            `ac=${(st.netOld !== 0 ? st.netNew / st.netOld : 99).toFixed(1)} ts=${st.topShare.toFixed(2)} amt=${amtSol.toFixed(3)}`,
        );
        held.set(mint, { opened: now, invested: amtSol, peakValue: 0, lastValue: 0, lastAddPrice: price, filled: false });
        t.entries += 1;
        slotsLeft -= 1;
      }
    }

    // 8) Guardrail pacing: tiny probe round trips while behind the absolute
    //    guardrail floor or its block-time pace. Never paused by the drawdown
    //    gate; probes keep risk tiny (0.012 SOL on liquid, mature curves).
    if (probes.size < MAX_PROBES && slotsLeft > 0 && orders.length < cap) {
      let pace = 0;
      if (firstTime !== null && lastTime !== null) pace = (lastTime - firstTime) / PACE_SECS;
      else if (firstSlot !== null && lastSlot !== null) pace = (lastSlot - firstSlot) / (SLOTS_PER_SEC * PACE_SECS);
      if (pace > 1) pace = 1;
      const needCoins = myCoins.size < TARGET_COINS_MIN || myCoins.size < Math.ceil(TARGET_COINS * pace);
      const needFills = myFills < TARGET_FILLS_MIN || myFills < Math.ceil(TARGET_FILLS * pace);
      if (needCoins || needFills) {
        for (const mint of tradedSet) {
          if (probes.size >= MAX_PROBES || orders.length >= cap || slotsLeft <= 0) break;
          if (held.has(mint) || probes.has(mint) || pendingOn(state, mint) || state.positions.has(mint)) continue;
          if (needCoins && !needFills && myCoins.has(mint)) continue; // prefer fresh coins for breadth
          const c = state.curves.get(mint);
          if (c === undefined || c.complete) continue;
          const t = tapeOf(mint);
          if (t.created === null || now - t.created < PROBE_MIN_AGE) continue;
          if (toSol(c.real_quote_reserves) < PROBE_MIN_RQ_SOL) continue;
          const amtL = toLamports(PROBE_SOL);
          if (amtL > state.maxBuyLamports(mint)) continue; // stays under the 1% reserve cap
          if (freeL < amtL + txL) break;
          orders.push({ side: 'buy', mint, quote_lamports: amtL, max_slippage_bps: BUY_SLIP_BPS });
          freeL -= amtL + txL;
          probes.set(mint, 'buying');
          slotsLeft -= 1;
        }
      }
    }

    return orders;
  },

  onDone(state: BotState, done: Done): void {
    const finalSol = toSol(done.account.cash_lamports);
    const pnl = finalSol - capitalSol;
    console.error(
      `[bot] done reason=${done.reason} finalCash=${finalSol.toFixed(6)} SOL capital=${capitalSol.toFixed(6)} SOL ` +
        `netPnL=${pnl.toFixed(6)} SOL ownFills=${myFills} ownCoins=${myCoins.size} ` +
        `peakEquity=${peakEquity.toFixed(6)} SOL maxDD=${(maxDd * 100).toFixed(2)}%`,
    );
  },
};

await runBot(bot);
