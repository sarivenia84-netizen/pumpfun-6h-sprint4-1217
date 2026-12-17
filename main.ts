// entry v4 — breadth pass: rotation probe engine + probe-to-rider graduation.
//
// Kept from the proven line (v3 discipline, untouched in spirit):
//   strict momentum funnel -> signal-strength tier sizing (fractions of each mint's own
//   per-batch order cap) -> 3x fee gate -> -5% pre-arm hard stop -> armed trail exit ->
//   drawdown gate; riders on near-complete curves with partial harvest; completion closes
//   (the harness's own) exempt from gates.
// New in v4 — the single goal of this pass, BREADTH:
//   rotation probes: one micro round trip (0.012 SOL buy) every PROBE_EVERY slots after the
//   opening stretch, walking the insertion-ordered curve list for liquid, active mints never
//   traded, capped at PROBE_MAX probes and PROBE_FEE_BUDGET total probe fees. Probes are
//   exempt from the fee gate by design (they pay their small fee deliberately to guarantee
//   the round-trip guardrail) and sell again the moment their fill lands. Probes double as
//   scouts: a probe on a near-complete curve that then shows strength graduates into a rider.
// Deterministic: every decision comes from state; no clock, no randomness, no environment.
// Diagnostics go to stderr only, one line at done.

import {
  runBot,
  LAMPORTS_PER_SOL,
  BPS,
  type BotState,
  type Batch,
  type Fill,
  type OrderInput,
} from './vendor/makefun-bot.ts';

const LAMP = LAMPORTS_PER_SOL;

// fees (hello fallbacks: protocol 95 + creator 30 bps per side; 5000 + 100000 lamports per order)
const FEE_BPS = 125n;
const TX_FEE = 105_000n;

// Curves complete at ~85.005 SOL of real quote reserves in this data; seed the reference
// there and keep learning it upward from CompleteEvents so the bands stay honest.
const COMPLETE_REF_SEED = 85_005_000_000n;

// ---------------------------------------------------------------- main entry funnel (strict)
const ENTRY_FROM_SLOT = 3_000; // opening stretch: no entries before this
const ENTRY_MIN_SEEN = 1_200; // slots since first seen in the window
const ENTRY_MIN_TRADES = 120;
const ENTRY_RESERVE_MIN = 2_500_000_000n; // per-batch cap >= 0.025 SOL there
const ENTRY_UPPER_FRAC = 75n; // % of the completion reference; near-complete is rider turf
const WINDOW = 300; // momentum lookback, slots
const ENTRY_MIN_SLOPE = 1.5; // % over the window
const ENTRY_MIN_NET = 1_200_000_000n; // net SOL bought over the window
const ENTRY_MIN_RATIO = 0.62;
const FEE_GATE_X = 3n; // projected gain must clear round-trip fees this many times
const PROJ_CAP = 30; // projected continuation cap, %
const TIER_FRACS = [0n, 50n, 70n, 90n]; // % of the mint's per-batch order cap, by rank
const TIER3_NET = 3_000_000_000n;
const TIER3_SLOPE = 6;
const TIER3_RATIO = 0.7;
const TIER2_NET = 2_000_000_000n;
const TIER2_SLOPE = 4.5;
const BUY_SLIP = 700;
const MIN_STAKE = 15_000_000n; // small stakes drown in tx fees
const REENTRY_COOLDOWN = 3_000;
const MAX_ENTRIES = 2;
const ENTRY_ROOM = 4; // enter while committed positions (incl pending) are below this

// ------------------------------------------------------------------ position management
const PREARM_STOP = -5; // hard stop before armed
const PREARM_TIME = 1_200; // slots; cut flats that never armed ...
const PREARM_TIME_MIN = 1; // ... unless already this far up
const ARM_PNL = 6; // arm at this gain
const TRAIL_PCT = 5; // armed trail from the peak
const FLIP_NET_SELL = 1_500_000_000n; // armed momentum-flip exit
const FLIP_RATIO = 0.35;
const EXIT_SLIP = 1200;
const RETRY_SLIP = 1500;
const MAX_SLIP = 5000;

// ---- riders (graduated probes on near-complete curves)
const RIDER_ZONE_FRAC = 75n; // % of the completion reference
const RIDER_STAKE = 750_000_000n;
const BUY_MARGIN_FRAC = 85n; // headroom under the per-batch order cap for graduation buys
const RIDER_MAX = 3;
const RIDER_SLIP = 700;
const RIDER_ARM = 8;
const RIDER_TRAIL = 6;
const RIDER_H1_PNL = 10;
const RIDER_H1_FRAC = 40n;
const RIDER_H2_PNL = 20;
const RIDER_H2_FRAC = 30n;
const RIDER_ROOM = 5;

// ------------------------------------------------------------------ probes (breadth engine)
const PROBE_FROM_SLOT = 1_500; // opening stretch first
const PROBE_EVERY = 1_600; // ~1 new probe coin per this many slots
const PROBE_STAKE = 12_000_000n; // just over the 0.01 SOL round-trip bar, not much larger
const PROBE_MAX = 70;
const PROBE_FEE_BUDGET = 500_000_000n;
const PROBE_MIN_SEEN = 1_500; // slots since first seen: mature in-view
const PROBE_MIN_TRADES = 60;
const PROBE_RESERVE_MIN = 2_500_000_000n; // liquid: the 0.012 SOL order is < 0.5% of reserves
const PROBE_COOLDOWN = 100_000; // long per-mint cooldown, effectively once per window
const PROBE_BUY_SLIP = 900;
const PROBE_SELL_SLIP = 2500;
const PROBE_ROOM = 4; // probe while committed positions are below this
const PROBE_RETRIES = 2;

// ------------------------------------------------------------------ drawdown gate
const DD_ON = 9;
const DD_OFF = 6;

// ------------------------------------------------------------------ strategy state

interface Trade { slot: number; buy: boolean; sol: bigint }
interface PricePt { slot: number; p: number }
interface Flow { evts: Trade[]; prices: PricePt[] }
interface Book {
  entrySlot: number;
  entryPrice: number;
  tier: number; // 1..3 main ranks, 4 = rider
  armed: boolean;
  peak: number;
  h1: boolean;
  h2: boolean;
  exit: boolean; // sticky: keep offering until out
  slip: number;
}
interface ProbeHold { slot: number; slip: number }
interface Room { comm: number; spend: bigint; free: bigint }

const flow = new Map<string, Flow>();
const seenAt = new Map<string, number>();
const book = new Map<string, Book>();
const probeHeld = new Map<string, ProbeHold>();
const riderMints = new Set<string>();
const traded = new Set<string>();
const lastExit = new Map<string, number>();
const entries = new Map<string, number>();
const probeLast = new Map<string, number>();
const pendingTier = new Map<string, number>();
let probeCursor = 0;
let probeCount = 0;
let probeFees = 0n;
let lastProbeSlot = -1_000_000;
let retryMint: string | null = null;
let retryTries = 0;
let riderTotal = 0;
let completeRef = COMPLETE_REF_SEED;
let peakEq = 0n;
let maxDd = 0;
let ddActive = false;
let idc = 1;

function nid(prefix: string): string {
  return `${prefix}${idc++}`;
}

function priceOf(s: BotState, mint: string): number {
  const c = s.curves.get(mint);
  if (c === undefined || c.virtual_token_reserves === 0n) return 0;
  return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
}

/** Rolling window stats for a mint: net bought SOL, buy share, and price slope since the window opened. */
function statsOf(s: BotState, mint: string): { net: bigint; ratio: number; slope: number } | null {
  const f = flow.get(mint);
  if (f === undefined || f.evts.length === 0) return null;
  const now = priceOf(s, mint);
  if (now <= 0) return null;
  let buy = 0n;
  let sell = 0n;
  for (const t of f.evts) {
    if (t.buy) buy += t.sol;
    else sell += t.sol;
  }
  const vol = buy + sell;
  const ref = f.prices.length > 0 ? f.prices[0].p : now;
  return {
    net: buy - sell,
    ratio: vol > 0n ? Number(buy) / Number(vol) : 0,
    slope: ref > 0 ? ((now - ref) / ref) * 100 : 0,
  };
}

function pendingOn(s: BotState, mint: string, side: 'buy' | 'sell'): boolean {
  for (const p of s.pending.values()) {
    if (p.order.side === side && p.order.mint === mint) return true;
  }
  return false;
}

/** Fully out of a mint: forget it as a position and start its cooldowns. */
function cleanup(mint: string, slot: number): void {
  book.delete(mint);
  probeHeld.delete(mint);
  riderMints.delete(mint);
  traded.add(mint);
  lastExit.set(mint, slot);
}

/** Mark-to-curve equity: cash plus held tokens at curve price minus an exit-fee haircut. */
function equityOf(s: BotState): bigint {
  let eq = s.cash;
  for (const [mint, h] of s.positions) {
    const c = s.curves.get(mint);
    if (c === undefined || c.virtual_token_reserves === 0n) {
      eq += h.cost_lamports;
      continue;
    }
    const val = (h.token_amount * c.virtual_quote_reserves) / c.virtual_token_reserves;
    eq += (val * (BPS - FEE_BPS)) / BPS;
  }
  return eq;
}

/** The 3x fee gate: projected continuation must clear round-trip curve fees plus tx fees three times over. */
function feeGate(stake: bigint, slope: number): boolean {
  const fees = (stake * 2n * FEE_BPS) / BPS + 2n * TX_FEE;
  const projPct = Math.min(slope * 2, PROJ_CAP);
  if (projPct <= 0) return false;
  const proj = (stake * BigInt(Math.round(projPct * 100))) / 10_000n;
  return proj >= fees * FEE_GATE_X;
}

// ------------------------------------------------------------------ fills

function processFill(s: BotState, f: Fill, slot: number): void {
  const id = f.client_id;
  const isProbe = id.startsWith('pb') || id.startsWith('ps');
  if (isProbe) probeFees += BigInt(f.fee_lamports) + BigInt(f.tx_fee_lamports);
  if (f.side === 'buy') {
    if (f.status === 'filled') {
      if (isProbe) {
        retryMint = null;
        retryTries = 0;
        const pos = s.positions.get(f.mint);
        if (pos !== undefined) probeHeld.set(f.mint, { slot, slip: PROBE_SELL_SLIP });
      } else if (id.startsWith('en') || id.startsWith('rd')) {
        const spent = BigInt(f.quote_lamports) - BigInt(f.fee_lamports);
        const toks = BigInt(f.token_amount);
        if (toks > 0n && spent > 0n) {
          const tier = pendingTier.get(id) ?? 1;
          book.set(f.mint, {
            entrySlot: slot,
            entryPrice: Number(spent) / Number(toks),
            tier,
            armed: false,
            peak: 0,
            h1: false,
            h2: false,
            exit: false,
            slip: EXIT_SLIP,
          });
          if (id.startsWith('en')) entries.set(f.mint, (entries.get(f.mint) ?? 0) + 1);
        }
      }
    } else if (isProbe) {
      // A probe buy that failed on tx gets a couple of immediate retries; a rejected one moves on.
      if (f.status === 'failed' && retryTries < PROBE_RETRIES) {
        retryMint = f.mint;
        retryTries++;
      } else {
        retryMint = null;
        retryTries = 0;
      }
    }
  } else if (f.status !== 'filled' && f.reason === 'max_slippage') {
    const bk = book.get(f.mint);
    if (bk !== undefined) bk.slip = Math.min(bk.slip + RETRY_SLIP, MAX_SLIP);
    const ph = probeHeld.get(f.mint);
    if (ph !== undefined) ph.slip = Math.min(ph.slip + RETRY_SLIP, MAX_SLIP);
  }
  pendingTier.delete(id);
  if (!s.positions.has(f.mint) && !pendingOn(s, f.mint, 'buy')) cleanup(f.mint, slot);
}

// ------------------------------------------------------------------ events

/** Fold this batch's events into the flow windows; returns the mints that traded, in order. */
function foldEvents(s: BotState, b: Batch): string[] {
  const touched = new Set<string>();
  const floor = b.slot - WINDOW - 20;
  for (const e of b.events) {
    if (e.event === 'CompleteEvent') {
      const c = s.curves.get(e.mint);
      if (c !== undefined && c.real_quote_reserves > completeRef) completeRef = c.real_quote_reserves;
      book.delete(e.mint);
      probeHeld.delete(e.mint);
      riderMints.delete(e.mint);
    } else if (e.event === 'TradeEvent') {
      const mint = e.mint;
      touched.add(mint);
      if (!seenAt.has(mint)) seenAt.set(mint, b.slot);
      let f = flow.get(mint);
      if (f === undefined) {
        f = { evts: [], prices: [] };
        flow.set(mint, f);
      }
      f.evts.push({ slot: b.slot, buy: e.is_buy, sol: BigInt(e.sol_amount) });
      const p = priceOf(s, mint);
      if (p > 0) f.prices.push({ slot: b.slot, p });
      while (f.evts.length > 0 && f.evts[0].slot < floor) f.evts.shift();
      while (f.prices.length > 0 && f.prices[0].slot < floor) f.prices.shift();
    }
  }
  return Array.from(touched);
}

// ------------------------------------------------------------------ exits

function manageExits(s: BotState, slot: number, orders: OrderInput[], room: Room): void {
  for (const [mint, bk] of book) {
    const c = s.curves.get(mint);
    if (c === undefined || c.complete) continue;
    const pos = s.positions.get(mint);
    if (pos === undefined) continue;
    const price = priceOf(s, mint);
    if (price <= 0) continue;
    const pnl = ((price - bk.entryPrice) / bk.entryPrice) * 100;
    const rider = bk.tier === 4;
    if (!bk.armed) {
      if (pnl <= PREARM_STOP) bk.exit = true;
      else if (!rider && slot - bk.entrySlot > PREARM_TIME && pnl < PREARM_TIME_MIN) bk.exit = true;
      else if (pnl >= (rider ? RIDER_ARM : ARM_PNL)) {
        bk.armed = true;
        bk.peak = price;
      }
    } else {
      if (price > bk.peak) bk.peak = price;
      if (price <= bk.peak * (1 - (rider ? RIDER_TRAIL : TRAIL_PCT) / 100)) bk.exit = true;
      else if (!rider) {
        const st = statsOf(s, mint);
        if (st !== null && -st.net >= FLIP_NET_SELL && st.ratio < FLIP_RATIO) bk.exit = true;
      }
    }
    if (bk.exit) {
      if (!pendingOn(s, mint, 'sell')) {
        orders.push({ side: 'sell', client_id: nid('xs'), mint, token_amount: pos.token_amount, max_slippage_bps: bk.slip });
        room.spend += TX_FEE;
      }
      continue;
    }
    if (rider && !pendingOn(s, mint, 'sell')) {
      if (!bk.h1 && pnl >= RIDER_H1_PNL) {
        const amt = (pos.token_amount * RIDER_H1_FRAC) / 100n;
        if (amt > 0n) {
          orders.push({ side: 'sell', client_id: nid('rh'), mint, token_amount: amt, max_slippage_bps: bk.slip });
          bk.h1 = true;
          room.spend += TX_FEE;
        }
      } else if (!bk.h2 && pnl >= RIDER_H2_PNL) {
        const amt = (pos.token_amount * RIDER_H2_FRAC) / 100n;
        if (amt > 0n) {
          orders.push({ side: 'sell', client_id: nid('rh'), mint, token_amount: amt, max_slippage_bps: bk.slip });
          bk.h2 = true;
          room.spend += TX_FEE;
        }
      }
    }
  }
}

// ------------------------------------------------------------------ probes and riders

/** Sell every held probe; if the coin is near-complete and strong, graduate it into a rider too. */
function manageProbes(s: BotState, slot: number, orders: OrderInput[], room: Room): void {
  for (const [mint, ph] of probeHeld) {
    const c = s.curves.get(mint);
    if (c === undefined || c.complete) {
      probeHeld.delete(mint);
      continue;
    }
    const pos = s.positions.get(mint);
    if (pos === undefined || pos.token_amount === 0n) {
      probeHeld.delete(mint);
      continue;
    }
    if (pendingOn(s, mint, 'sell')) continue;
    orders.push({ side: 'sell', client_id: nid('ps'), mint, token_amount: pos.token_amount, max_slippage_bps: ph.slip });
    room.spend += TX_FEE;
    const rider = graduation(s, mint, room);
    if (rider !== null) orders.push(rider);
  }
}

/** A probed near-complete curve showing strength graduates into a rider position (bigger stake). */
function graduation(s: BotState, mint: string, room: Room): OrderInput | null {
  if (riderMints.size >= RIDER_MAX || book.has(mint) || riderMints.has(mint)) return null;
  if (room.comm >= RIDER_ROOM) return null;
  const c = s.curves.get(mint);
  if (c === undefined || c.complete) return null;
  if (c.real_quote_reserves < (completeRef * RIDER_ZONE_FRAC) / 100n) return null;
  const st = statsOf(s, mint);
  if (st === null) return null;
  if (st.ratio < ENTRY_MIN_RATIO || st.net < ENTRY_MIN_NET || st.slope < ENTRY_MIN_SLOPE) return null;
  let stake = (s.maxBuyLamports(mint) * BUY_MARGIN_FRAC) / 100n;
  if (stake > RIDER_STAKE) stake = RIDER_STAKE;
  if (stake < MIN_STAKE) return null;
  const need = stake + 2n * TX_FEE;
  if (room.free - room.spend < need) return null;
  riderMints.add(mint);
  riderTotal++;
  room.comm++;
  room.spend += need;
  const id = nid('rd');
  pendingTier.set(id, 4);
  return { side: 'buy', client_id: id, mint, quote_lamports: stake, max_slippage_bps: RIDER_SLIP };
}

/** Insertion-ordered rotation over liquid, active mints never traded; long per-mint cooldown. */
function pickProbe(s: BotState, slot: number): string | null {
  const keys = Array.from(s.curves.keys());
  if (keys.length === 0) return null;
  const start = probeCursor % keys.length;
  for (let i = 0; i < keys.length; i++) {
    const idx = (start + i) % keys.length;
    const mint = keys[idx]!;
    const c = s.curves.get(mint)!;
    if (c.complete) continue;
    if (c.trades < PROBE_MIN_TRADES) continue;
    if (c.real_quote_reserves < PROBE_RESERVE_MIN) continue;
    if (traded.has(mint) || book.has(mint) || probeHeld.has(mint) || riderMints.has(mint)) continue;
    if (pendingOn(s, mint, 'buy') || pendingOn(s, mint, 'sell')) continue;
    const seen = seenAt.get(mint);
    if (seen === undefined || slot - seen < PROBE_MIN_SEEN) continue;
    const pl = probeLast.get(mint);
    if (pl !== undefined && slot - pl < PROBE_COOLDOWN) continue;
    probeCursor = idx + 1;
    return mint;
  }
  return null;
}

function manageProbeBuy(s: BotState, slot: number, orders: OrderInput[], room: Room): void {
  if (probeCount >= PROBE_MAX || probeFees >= PROBE_FEE_BUDGET) return;
  if (room.comm >= PROBE_ROOM) return;
  let mint: string | null = null;
  if (retryMint !== null) {
    const c = s.curves.get(retryMint);
    if (c !== undefined && !c.complete) mint = retryMint;
    else {
      retryMint = null;
      retryTries = 0;
    }
  } else {
    if (slot < PROBE_FROM_SLOT || slot - lastProbeSlot < PROBE_EVERY) return;
    mint = pickProbe(s, slot);
    if (mint === null) return;
    lastProbeSlot = slot;
    probeCount++;
    probeLast.set(mint, slot);
  }
  const need = PROBE_STAKE + 2n * TX_FEE;
  if (room.free - room.spend < need) return;
  if (s.maxBuyLamports(mint) < PROBE_STAKE) return;
  orders.push({ side: 'buy', client_id: nid('pb'), mint, quote_lamports: PROBE_STAKE, max_slippage_bps: PROBE_BUY_SLIP });
  room.comm++;
  room.spend += need;
}

// ------------------------------------------------------------------ entries

function manageEntries(
  s: BotState,
  slot: number,
  touched: string[],
  orders: OrderInput[],
  room: Room,
  ddActive: boolean,
): void {
  if (ddActive || slot < ENTRY_FROM_SLOT) return;
  const upper = (completeRef * ENTRY_UPPER_FRAC) / 100n;
  const cands: { mint: string; tier: number; stake: bigint; net: bigint }[] = [];
  for (const mint of touched) {
    if (book.has(mint) || probeHeld.has(mint) || riderMints.has(mint)) continue;
    if (pendingOn(s, mint, 'buy') || pendingOn(s, mint, 'sell')) continue;
    const le = lastExit.get(mint);
    if (le !== undefined && slot - le < REENTRY_COOLDOWN) continue;
    if ((entries.get(mint) ?? 0) >= MAX_ENTRIES) continue;
    const c = s.curves.get(mint);
    if (c === undefined || c.complete) continue;
    const seen = seenAt.get(mint);
    if (seen === undefined || slot - seen < ENTRY_MIN_SEEN) continue;
    if (c.trades < ENTRY_MIN_TRADES) continue;
    if (c.real_quote_reserves < ENTRY_RESERVE_MIN || c.real_quote_reserves > upper) continue;
    const st = statsOf(s, mint);
    if (st === null) continue;
    if (st.ratio < ENTRY_MIN_RATIO || st.net < ENTRY_MIN_NET || st.slope < ENTRY_MIN_SLOPE) continue;
    let tier = 1;
    if (st.net >= TIER3_NET && st.slope >= TIER3_SLOPE && st.ratio >= TIER3_RATIO) tier = 3;
    else if (st.net >= TIER2_NET && st.slope >= TIER2_SLOPE) tier = 2;
    const maxBuy = s.maxBuyLamports(mint);
    const stake = (maxBuy * TIER_FRACS[tier]) / 100n;
    if (stake < MIN_STAKE) continue;
    if (!feeGate(stake, st.slope)) continue;
    cands.push({ mint, tier, stake, net: st.net });
  }
  // strongest first; deterministic tie-break on net flow then mint
  cands.sort((a, b2) => (b2.tier - a.tier) || (a.net > b2.net ? -1 : a.net < b2.net ? 1 : a.mint < b2.mint ? -1 : 1));
  for (const cd of cands) {
    if (orders.length >= s.hello.caps.max_orders_per_batch) return;
    if (room.comm >= ENTRY_ROOM) return;
    const need = cd.stake + 2n * TX_FEE;
    if (room.free - room.spend < need) continue;
    const id = nid('en');
    pendingTier.set(id, cd.tier);
    orders.push({ side: 'buy', client_id: id, mint: cd.mint, quote_lamports: cd.stake, max_slippage_bps: BUY_SLIP });
    room.comm++;
    room.spend += need;
  }
}

// ------------------------------------------------------------------ the loop

function onBatch(s: BotState, b: Batch): OrderInput[] {
  for (const f of b.fills) processFill(s, f, b.slot);
  const touched = foldEvents(s, b);

  const eq = equityOf(s);
  if (eq > peakEq) peakEq = eq;
  const dd = peakEq > 0n ? (Number(peakEq - eq) / Number(peakEq)) * 100 : 0;
  if (dd > maxDd) maxDd = dd;
  ddActive = ddActive ? dd < DD_OFF : dd >= DD_ON;

  const orders: OrderInput[] = [];
  const room: Room = { comm: s.committedPositionCount(), spend: 0n, free: s.freeCashLamports() };
  manageExits(s, b.slot, orders, room);
  manageProbes(s, b.slot, orders, room);
  manageEntries(s, b.slot, touched, orders, room, ddActive);
  manageProbeBuy(s, b.slot, orders, room);
  const cap = s.hello.caps.max_orders_per_batch;
  return orders.length > cap ? orders.slice(0, cap) : orders;
}

await runBot({
  onHello(s) {
    peakEq = BigInt(s.hello.capital.lamports);
  },
  onBatch(s, b) {
    return onBatch(s, b);
  },
  onDone(_s, d) {
    const sol = (n: bigint) => (Number(n) / 1e9).toFixed(4);
    console.error(
      `[v4] ${d.reason}: probes=${probeCount} probeFees=${sol(probeFees)}SOL riders=${riderTotal} ddPeak=${maxDd.toFixed(2)}%`,
    );
  },
});
