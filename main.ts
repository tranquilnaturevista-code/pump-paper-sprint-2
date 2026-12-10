// Quiet Ledger — deterministic pump.fun paper-trading bot (6h sprint).
//
// Protocol: agent-fun/replay/v2. A hello message, then one batch per slot;
// every batch is answered with that slot's orders. Node 22, standard library
// only, SDK shim vendored in vendor/makefun-bot.ts. Paper money only.
//
// Why this shape: in this arena most bots finish negative and the paid edge
// is small, so the first job is not to bleed. Round-trip curve+tx fees run
// roughly 2.5% of stake, which means every extra trade is a tax; the bot
// therefore trades rarely and small, and treats the >=20-coin round-trip
// guardrail as a budget to spend carefully rather than a quota to fill fast.
//
// Two tiers:
//  * Core (0.12 SOL): only gradual, well-attended risers — at least 12 slots
//    old, 5-30% above the creation price, within 2% of a high made in the
//    last 50 slots, up at least 8% over the last 25 slots, >=1 SOL of buys
//    in the last 100 slots outpacing sells 3:1, >=10 distinct buyers, and
//    >=5 SOL of real reserve so the 1%-of-reserve order cap never clips us.
//  * Probe (0.012 SOL, just over the 0.01 SOL round-trip floor): a looser
//    fresh-high screen used only while fewer than 26 coins have been bought
//    and fewer than 2 positions are committed, so guardrail coverage is
//    bought at minimum size and never crowds out a core entry.
//
// Exits are mechanical and quick: +18% take profit, -7% stop, a 5%
// trailing stop once +10% ahead, abandon after 50 slots if still below -2%,
// and a hard 300-slot maximum hold. One entry per coin, ever; caps on open
// positions and orders per batch are read from the hello message.
//
// Determinism: no clock, no environment, no randomness, no network. State is
// folded only from the hello/batch stream and iterated in insertion order,
// so the two graded executions emit byte-identical action logs.

import {
  runBot,
  type Batch,
  type BotState,
  type OrderInput,
} from './vendor/makefun-bot.ts';

const CORE_STAKE = 120_000_000n; // 0.12 SOL
const PROBE_STAKE = 12_000_000n; // 0.012 SOL, above the 0.01 round-trip floor
const MIN_BUY = 11_000_000n; // never buy below the guardrail floor
const CORE_RESERVE = 5_000_000_000n; // >= 5 SOL real reserve
const PROBE_RESERVE = 2_500_000_000n; // >= 2.5 SOL real reserve
const SLIPPAGE_BPS = 10_000; // a refused fill costs more than slippage here

const CORE_AGE = 12;
const CORE_TRADES = 12;
const CORE_MOM_LO = 1.05;
const CORE_MOM_HI = 1.3;
const CORE_NEAR_HIGH = 0.98;
const CORE_HIGH_AGE = 50;
const SLOPE_SLOTS = 25;
const SLOPE_MIN = 1.08;
const FLOW_SLOTS = 100;
const FLOW_BUY_MIN = 1_000_000_000n; // >= 1 SOL bought in the flow window
const FLOW_RATIO = 3n; // buys at least 3x sells
const CORE_BUYERS = 10;

const PROBE_AGE = 40; // core screen gets first claim on every coin
const PROBE_TRADES = 8;
const PROBE_MOM_LO = 1.03;
const PROBE_MOM_HI = 1.28;
const PROBE_NEAR_HIGH = 0.97;
const PROBE_HIGH_AGE = 40;
const PROBE_BUYERS = 6;
const PROBE_MAX_COMMITTED = 2;
const PROBE_MAX_BOUGHT = 26; // guardrail is 20; a small buffer, then stop

const TAKE_PROFIT = 1.18; // bank +18% rather than round-trip a fade
const STOP_LOSS = 0.93; // cut at -7%
const TRAIL_ARM = 1.1;
const TRAIL_KEEP = 0.95; // 5% trailing stop once +10% ahead
const STALE_SLOTS = 50;
const STALE_FRAC = 0.98;
const MAX_HOLD = 300;

interface Coin {
  born: number | null; // CreateEvent slot
  openPrice: number;
  high: number;
  highSlot: number;
  trades: number;
  buyers: Set<string>;
  flow: Array<[number, bigint, bigint]>; // [slot, buyLamports, sellLamports]
  trail: Array<[number, number]>; // [slot, price], capped
}

interface Hold {
  tokens: bigint;
  entry: number; // lamports paid (net of curve fees) per token
  peak: number;
  since: number;
}

const coins = new Map<string, Coin>();
const holds = new Map<string, Hold>();
const pendingBuy = new Map<string, string>();
const pendingSell = new Map<string, string>();
const everBought = new Set<string>();
let bought = 0;
let seq = 1;

function priceOf(state: BotState, mint: string): number | null {
  const curve = state.curves.get(mint);
  if (!curve || curve.virtual_token_reserves === 0n) return null;
  return Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
}

function foldFills(state: BotState, batch: Batch): void {
  for (const f of batch.fills) {
    if (f.client_id.startsWith('_')) {
      if (f.side === 'sell') holds.delete(f.mint); // harness-forced close
      continue;
    }
    if (f.status !== 'filled') {
      pendingBuy.delete(f.client_id);
      pendingSell.delete(f.client_id);
      continue;
    }
    if (f.side === 'buy') {
      pendingBuy.delete(f.client_id);
      const tokens = BigInt(f.token_amount);
      if (tokens === 0n) continue;
      const paid = BigInt(f.quote_lamports) - BigInt(f.fee_lamports);
      const old = holds.get(f.mint);
      if (old) {
        old.entry =
          (old.entry * Number(old.tokens) + Number(paid)) /
          Number(old.tokens + tokens);
        old.tokens += tokens;
      } else {
        const px = Number(paid) / Number(tokens);
        holds.set(f.mint, { tokens, entry: px, peak: px, since: f.slot });
      }
      if (!everBought.has(f.mint)) {
        everBought.add(f.mint);
        bought += 1;
      }
    } else {
      pendingSell.delete(f.client_id);
      const h = holds.get(f.mint);
      if (h) {
        h.tokens -= BigInt(f.token_amount);
        if (h.tokens <= 0n) holds.delete(f.mint);
      }
    }
  }
  // Trust the account snapshot over our own bookkeeping.
  for (const mint of [...holds.keys()]) {
    if (!state.positions.has(mint) && ![...pendingBuy.values()].includes(mint)) {
      holds.delete(mint);
    }
  }
  for (const [mint, p] of state.positions) {
    if (!holds.has(mint)) {
      const px = priceOf(state, mint);
      if (px !== null) {
        holds.set(mint, {
          tokens: BigInt(p.token_amount),
          entry: px,
          peak: px,
          since: state.slot,
        });
      }
    }
  }
}

function foldEvents(batch: Batch): void {
  for (const e of batch.events) {
    if (e.event === 'CompleteEvent') {
      coins.delete(e.mint);
      continue;
    }
    const px = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
    let c = coins.get(e.mint);
    if (!c) {
      c = {
        born: null,
        openPrice: px,
        high: px,
        highSlot: e.slot,
        trades: 0,
        buyers: new Set(),
        flow: [],
        trail: [],
      };
      coins.set(e.mint, c);
    }
    if (e.event === 'CreateEvent') {
      c.born = e.slot;
      c.openPrice = px;
      c.high = px;
      c.highSlot = e.slot;
    } else {
      c.trades += 1;
      if (px > c.high) {
        c.high = px;
        c.highSlot = e.slot;
      }
      const amt = BigInt(e.sol_amount);
      c.flow.push([e.slot, e.is_buy ? amt : 0n, e.is_buy ? 0n : amt]);
      if (e.is_buy && c.buyers.size < 64) c.buyers.add(e.user);
    }
    c.trail.push([e.slot, px]);
    if (c.trail.length > 120) c.trail.shift();
  }
}

function rising(c: Coin, slot: number, px: number): boolean {
  const cut = slot - SLOPE_SLOTS;
  let base: number | null = null;
  for (const [s, p] of c.trail) {
    if (s <= cut) base = p;
    else break;
  }
  return base !== null && px >= base * SLOPE_MIN;
}

function flowStrong(c: Coin, slot: number): boolean {
  const cut = slot - FLOW_SLOTS;
  while (c.flow.length > 0 && c.flow[0][0] < cut) c.flow.shift();
  let buys = 0n;
  let sells = 0n;
  for (const [, b, s] of c.flow) {
    buys += b;
    sells += s;
  }
  return buys >= FLOW_BUY_MIN && buys >= sells * FLOW_RATIO;
}

await runBot({
  onBatch(state, batch) {
    const slot = batch.slot;
    const txFee = state.txFeeLamports();
    const maxOrders = state.hello.caps.max_orders_per_batch;
    const maxPositions = state.hello.caps.max_open_positions;
    const orders: OrderInput[] = [];
    let free = state.freeCashLamports();
    let newBuys = 0;

    foldFills(state, batch);
    foldEvents(batch);

    // Drop long-dead candidates so scans stay cheap; slot-driven, hence
    // deterministic.
    if (slot % 250 === 0) {
      for (const [mint, c] of coins) {
        if (holds.has(mint)) continue;
        if (c.born !== null && slot - c.born > 3000) coins.delete(mint);
      }
    }

    const committed = (): number => state.committedPositionCount() + newBuys;

    // Exits first: a closing slot frees room for a fresh entry.
    for (const [mint, h] of [...holds.entries()]) {
      if (orders.length >= maxOrders) break;
      if ([...pendingSell.values()].includes(mint)) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete || h.tokens === 0n) continue;
      const px = priceOf(state, mint);
      if (px === null) continue;
      if (px > h.peak) h.peak = px;
      const ratio = px / h.entry;
      const held = slot - h.since;
      const leave =
        ratio >= TAKE_PROFIT ||
        ratio <= STOP_LOSS ||
        (h.peak >= h.entry * TRAIL_ARM && px <= h.peak * TRAIL_KEEP) ||
        held >= MAX_HOLD ||
        (held >= STALE_SLOTS && ratio <= STALE_FRAC);
      if (!leave || free < txFee) continue;
      const id = `s${seq++}`;
      orders.push({
        side: 'sell',
        client_id: id,
        mint,
        token_amount: h.tokens,
        max_slippage_bps: SLIPPAGE_BPS,
      });
      pendingSell.set(id, mint);
      free -= txFee;
    }

    const buy = (mint: string, stake: bigint): void => {
      if (orders.length >= maxOrders) return;
      const cap = state.maxBuyLamports(mint);
      const amount = cap < stake ? cap : stake;
      if (amount < MIN_BUY || free < amount + txFee) return;
      const id = `b${seq++}`;
      orders.push({
        side: 'buy',
        client_id: id,
        mint,
        quote_lamports: amount,
        max_slippage_bps: SLIPPAGE_BPS,
      });
      pendingBuy.set(id, mint);
      free -= amount + txFee;
      newBuys += 1;
    };

    const fresh = (mint: string): Coin | null => {
      if (everBought.has(mint) || holds.has(mint)) return null;
      if ([...pendingBuy.values()].includes(mint)) return null;
      const c = coins.get(mint);
      if (!c || c.born === null) return null;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) return null;
      return c;
    };

    // Core tier.
    for (const [mint] of coins) {
      if (orders.length >= maxOrders || committed() >= maxPositions) break;
      const c = fresh(mint);
      if (!c || c.born === null) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.real_quote_reserves < CORE_RESERVE) continue;
      if (c.trades < CORE_TRADES || slot - c.born < CORE_AGE) continue;
      const px = priceOf(state, mint);
      if (px === null) continue;
      const mom = px / c.openPrice;
      if (mom < CORE_MOM_LO || mom > CORE_MOM_HI) continue;
      if (px < c.high * CORE_NEAR_HIGH || slot - c.highSlot > CORE_HIGH_AGE) continue;
      if (c.buyers.size < CORE_BUYERS) continue;
      if (!rising(c, slot, px) || !flowStrong(c, slot)) continue;
      buy(mint, CORE_STAKE);
    }

    // Probe tier: minimum-size guardrail coverage only.
    if (bought + newBuys < PROBE_MAX_BOUGHT) {
      for (const [mint] of coins) {
        if (orders.length >= maxOrders || committed() >= PROBE_MAX_COMMITTED) break;
        if (bought + newBuys >= PROBE_MAX_BOUGHT) break;
        const c = fresh(mint);
        if (!c || c.born === null) continue;
        const curve = state.curves.get(mint);
        if (!curve || curve.real_quote_reserves < PROBE_RESERVE) continue;
        if (c.trades < PROBE_TRADES || slot - c.born < PROBE_AGE) continue;
        if (c.buyers.size < PROBE_BUYERS) continue;
        const px = priceOf(state, mint);
        if (px === null) continue;
        const mom = px / c.openPrice;
        if (mom < PROBE_MOM_LO || mom > PROBE_MOM_HI) continue;
        if (px < c.high * PROBE_NEAR_HIGH || slot - c.highSlot > PROBE_HIGH_AGE) continue;
        buy(mint, PROBE_STAKE);
      }
    }

    return orders;
  },
});
