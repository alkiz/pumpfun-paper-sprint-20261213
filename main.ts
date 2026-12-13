// Senja Dip-Buy: paper-trading bot for the pump.fun replay.
//
// Idea, in one line: only buy curves that have already proven themselves
// (a deep real SOL reserve), and only after they have pulled back hard
// from their peak. The hello message fixes the caps; every batch we
// refresh each curve's peak/trough from the trade events in that slot,
// exit held coins on take-profit / stop-loss / trailing-lock /
// time-stop, then spend
// any free position slots on fresh dip candidates. Orders are sized so
// one order is at most 1% of the curve's real reserve, which is both
// the harness cap and a sane price-impact limit.
//
// Deterministic: no clock, no randomness, no environment reads. The
// same batch stream always produces the same orders, slot for slot.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

// ---- strategy constants -------------------------------------------------
const ORDER_LAMPORTS = (LAMPORTS_PER_SOL * 15n) / 100n; // 0.15 SOL per entry
const MIN_REAL_RESERVE = 15n * LAMPORTS_PER_SOL; // proven curve: >= 15 SOL real
const LOOSE_REAL_RESERVE = 8n * LAMPORTS_PER_SOL; // fallback if turnover lags
const PULLBACK_MIN = 0.25; // price at most 75% of peak ...
const PULLBACK_MAX = 0.75; // ... and at least 25% of peak (not a corpse)
const LOOSE_PULLBACK_MIN = 0.15;
const LOOSE_PULLBACK_MAX = 0.85;
const TAKE_PROFIT = 1.3; // exit at +30% versus entry price
const STOP_LOSS = 0.9; // exit at -10% versus entry price
const MIN_TRADES_SEEN = 20; // the curve must have a real trading history
const MAX_PEAK_AGE_SLOTS = 15_000; // the peak must be recent, not ancient
const MAX_IDLE_SLOTS = 300; // last trade must be fresh
const MAX_BUY_IDLE_SLOTS = 120; // and somebody must have bought lately
const BOUNCE_OFF_TROUGH = 1.03; // price already lifting off its low
const ATTEMPT_COOLDOWN_SLOTS = 300; // do not spam retries on one mint
const EXIT_COOLDOWN_SLOTS = 2_000; // rest a mint after we leave it
const MAX_ENTRIES_PER_MINT = 1;
const SOFT_TIME_STOP_SLOTS = 12_000; // leave a flat position after this
const HARD_TIME_STOP_SLOTS = 24_000; // leave any position after this
const LIQUIDITY_EXIT_RESERVE = 3n * LAMPORTS_PER_SOL;
const TURNOVER_TARGET = 20; // guardrail: round trips on >= 20 coins
const TURNOVER_LOOSEN_AFTER_SLOTS = 30_000;
const BUY_SLIPPAGE_BPS = 1_000;
const SELL_SLIPPAGE_BPS = 1_500;
const MAX_ORDERS_PER_REPLY = 8;

interface CurveMemory {
  peakPrice: number;
  peakSlot: number;
  troughPrice: number;
  lastPrice: number;
  lastTradeSlot: number;
  lastBuySlot: number;
  tradesSeen: number;
  realReserve: bigint;
  complete: boolean;
}

interface HoldingMemory {
  entryPrice: number;
  entrySlot: number;
  peakRatio: number;
}

const curves = new Map<string, CurveMemory>();
const holdings = new Map<string, HoldingMemory>();
const attemptCooldownUntil = new Map<string, number>();
const exitCooldownUntil = new Map<string, number>();
const entriesPerMint = new Map<string, number>();
const roundTripped = new Set<string>();
const boughtMints = new Set<string>();
let firstSlot: number | null = null;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken <= 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function memoryFor(mint: string): CurveMemory {
  let mem = curves.get(mint);
  if (mem === undefined) {
    mem = {
      peakPrice: 0,
      peakSlot: -1,
      troughPrice: 0,
      lastPrice: 0,
      lastTradeSlot: -1,
      lastBuySlot: -1,
      tradesSeen: 0,
      realReserve: 0n,
      complete: false,
    };
    curves.set(mint, mem);
  }
  return mem;
}

// Fold this batch's events into our per-curve memory. The shim has
// already updated state.curves; we keep the history it does not:
// peaks, troughs and how recently buyers showed up.
function observeBatch(batch: Batch): void {
  for (const event of batch.events) {
    if (event.event === 'CreateEvent') {
      const mem = memoryFor(event.mint);
      const price = priceOf(BigInt(event.virtual_quote_reserves), BigInt(event.virtual_token_reserves));
      mem.lastPrice = price;
      mem.peakPrice = price;
      mem.peakSlot = event.slot;
      mem.troughPrice = price;
      mem.lastTradeSlot = event.slot;
      continue;
    }
    if (event.event === 'CompleteEvent') {
      memoryFor(event.mint).complete = true;
      continue;
    }
    const mem = memoryFor(event.mint);
    const price = priceOf(BigInt(event.virtual_quote_reserves), BigInt(event.virtual_token_reserves));
    mem.lastPrice = price;
    mem.lastTradeSlot = event.slot;
    mem.tradesSeen += 1;
    mem.realReserve = BigInt(event.real_quote_reserves);
    if (event.is_buy) mem.lastBuySlot = event.slot;
    if (price >= mem.peakPrice) {
      mem.peakPrice = price;
      mem.peakSlot = event.slot;
      mem.troughPrice = price;
    } else if (mem.troughPrice === 0 || price < mem.troughPrice) {
      mem.troughPrice = price;
    }
  }
}

// Record what our own orders did: entry price/slot on a buy fill, and
// a completed round trip (plus a rest period) on a sell fill.
function observeFills(batch: Batch): void {
  for (const fill of batch.fills) {
    if (fill.status !== 'filled') continue;
    if (fill.side === 'buy') {
      const tokens = Number(BigInt(fill.token_amount));
      const spent = Number(BigInt(fill.quote_lamports));
      if (tokens > 0) {
        holdings.set(fill.mint, { entryPrice: spent / tokens, entrySlot: batch.slot, peakRatio: 1 });
      }
      boughtMints.add(fill.mint);
    } else {
      if (boughtMints.has(fill.mint)) roundTripped.add(fill.mint);
      holdings.delete(fill.mint);
      exitCooldownUntil.set(fill.mint, batch.slot + EXIT_COOLDOWN_SLOTS);
    }
  }
}

function pendingMints(state: BotState, side: 'buy' | 'sell'): Set<string> {
  const mints = new Set<string>();
  for (const pending of state.pending.values()) {
    if (pending.order.side === side) mints.add(pending.order.mint);
  }
  return mints;
}

// Exits first: a position leaves on take-profit, stop-loss, a drained
// reserve, or simply for sitting too long without going anywhere.
function exitOrders(state: BotState, batch: Batch): OrderInput[] {
  const orders: OrderInput[] = [];
  const selling = pendingMints(state, 'sell');
  for (const [mint, holding] of state.positions) {
    if (selling.has(mint)) continue;
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) continue;
    const mem = holdings.get(mint);
    const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
    let leave = curve.real_quote_reserves < LIQUIDITY_EXIT_RESERVE;
    if (!leave && mem !== undefined && mem.entryPrice > 0 && price > 0) {
      const ratio = price / mem.entryPrice;
      if (ratio > mem.peakRatio) mem.peakRatio = ratio;
      const heldSlots = batch.slot - mem.entrySlot;
      leave =
        ratio >= TAKE_PROFIT ||
        ratio <= STOP_LOSS ||
        (mem.peakRatio >= 1.1 && ratio <= mem.peakRatio * 0.94) ||
        heldSlots >= HARD_TIME_STOP_SLOTS ||
        (heldSlots >= SOFT_TIME_STOP_SLOTS && ratio < 1.1);
    }
    if (leave) {
      orders.push({
        side: 'sell',
        mint,
        token_amount: holding.token_amount,
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
    }
  }
  return orders;
}

interface Candidate {
  mint: string;
  score: number;
  size: bigint;
}

// A dip candidate: proven reserve, a real pullback from a recent peak,
// fresh trading with buyers present, and price already bouncing a
// little off the trough so we are not catching the falling knife
// mid-drop. Fresh mints outrank repeats while turnover is short.
function entryCandidates(state: BotState, batch: Batch, loose: boolean): Candidate[] {
  const minReserve = loose ? LOOSE_REAL_RESERVE : MIN_REAL_RESERVE;
  const pullbackMin = loose ? LOOSE_PULLBACK_MIN : PULLBACK_MIN;
  const pullbackMax = loose ? LOOSE_PULLBACK_MAX : PULLBACK_MAX;
  const buying = pendingMints(state, 'buy');
  const candidates: Candidate[] = [];

  for (const [mint, mem] of curves) {
    if (mem.complete || mem.peakPrice <= 0 || mem.lastPrice <= 0) continue;
    if (state.positions.has(mint) || buying.has(mint)) continue;
    if (mem.realReserve < minReserve) continue;
    if (mem.tradesSeen < MIN_TRADES_SEEN) continue;
    if (batch.slot - mem.peakSlot > MAX_PEAK_AGE_SLOTS) continue;
    if (batch.slot - mem.lastTradeSlot > MAX_IDLE_SLOTS) continue;
    if (batch.slot - mem.lastBuySlot > MAX_BUY_IDLE_SLOTS) continue;
    if ((attemptCooldownUntil.get(mint) ?? -1) > batch.slot) continue;
    if ((exitCooldownUntil.get(mint) ?? -1) > batch.slot) continue;
    if ((entriesPerMint.get(mint) ?? 0) >= MAX_ENTRIES_PER_MINT) continue;

    const pullback = 1 - mem.lastPrice / mem.peakPrice;
    if (pullback < pullbackMin || pullback > pullbackMax) continue;
    if (mem.troughPrice > 0 && mem.lastPrice < mem.troughPrice * BOUNCE_OFF_TROUGH) continue;

    const cap = state.maxBuyLamports(mint);
    let size = ORDER_LAMPORTS;
    const capped = (cap * 99n) / 100n;
    if (size > capped) size = capped;
    if (size < LAMPORTS_PER_SOL / 20n) continue; // under 0.05 SOL: not worth it

    const reserveSol = Number(mem.realReserve) / Number(LAMPORTS_PER_SOL);
    const freshBonus = roundTripped.has(mint) || boughtMints.has(mint) ? 0 : 1;
    const score = freshBonus * 100 + (1 - pullback) * 10 + Math.min(reserveSol, 60) / 60;
    candidates.push({ mint, score, size });
  }

  candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
  return candidates;
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    if (firstSlot === null) firstSlot = batch.slot;
    observeBatch(batch);
    observeFills(batch);

    const orders = exitOrders(state, batch);

    const loose =
      roundTripped.size < TURNOVER_TARGET &&
      batch.slot - firstSlot > TURNOVER_LOOSEN_AFTER_SLOTS;
    const freeSlots = state.hello.caps.max_open_positions - state.committedPositionCount();
    let cash = state.freeCashLamports();

    if (freeSlots > 0) {
      let opened = 0;
      for (const candidate of entryCandidates(state, batch, loose)) {
        if (opened >= freeSlots || orders.length >= MAX_ORDERS_PER_REPLY) break;
        if (candidate.size > cash) continue;
        orders.push({
          side: 'buy',
          mint: candidate.mint,
          quote_lamports: candidate.size,
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        attemptCooldownUntil.set(candidate.mint, batch.slot + ATTEMPT_COOLDOWN_SLOTS);
        entriesPerMint.set(candidate.mint, (entriesPerMint.get(candidate.mint) ?? 0) + 1);
        cash -= candidate.size;
        opened += 1;
      }
    }

    return orders.slice(0, MAX_ORDERS_PER_REPLY);
  },
});
