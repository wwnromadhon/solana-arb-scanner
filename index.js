// index.js
//
// Solana Cross-DEX Arbitrage Scanner
// ------------------------------------
// Real-time monitoring tool that detects price discrepancies for the
// same token across different liquidity pools on Solana (e.g. a token
// trading at a different price on Meteora DLMM vs. Pump.fun AMM vs.
// Raydium), and checks whether that discrepancy is large enough to be
// profitable after AMM fees and price impact.
//
// WHY THIS EXISTS
// When a token has liquidity spread across multiple pools (common right
// after a token "graduates" from a bonding curve to a standard AMM, or
// for any token with organic multi-DEX listings), those pools don't
// always stay perfectly in sync. Momentary price gaps appear and are
// usually closed within seconds by arbitrage bots. This tool answers a
// simple research question: using only free, publicly available
// infrastructure (no paid Geyser/gRPC node), how often can we detect
// and confirm a real, executable gap in near real-time?
//
// HOW IT WORKS
// 1. DISCOVERY: every few minutes, pull the current "Top Traded" token
//    list from Jupiter's Tokens API (so the watchlist stays fresh
//    instead of a static, aging list). For each candidate, look up its
//    liquidity pools via DexScreener and keep tokens that have >= 2
//    pools with meaningful liquidity.
// 2. REAL-TIME DETECTION: instead of polling REST APIs on a fixed
//    interval (slow, always a step behind), subscribe via WebSocket
//    (Solana's `logsSubscribe` JSON-RPC method) to each pool's account
//    address. The moment any transaction touches that pool, we get
//    pushed a notification -- no polling delay.
// 3. CONFIRMATION: on each notification, query Jupiter's Quote API
//    twice -- once routing through the token's best pool, once routing
//    through an alternate pool (using `excludeDexes`) -- and compare a
//    round-trip buy/sell. Jupiter's quotes already account for AMM
//    fees and price impact, so a positive result here is a real,
//    executable arbitrage opportunity at that exact moment, not a
//    stale/cached price difference.
//
// This is a PURE MONITORING / SIMULATION tool. It only requests price
// quotes -- it never constructs, signs, or sends a transaction, and
// never touches a wallet or private key.
//
// SETUP
//   1. npm install
//   2. Set the JUPITER_API_KEY environment variable (free key from
//      https://portal.jup.ag)
//   3. node index.js
//   4. Let it run, then Ctrl+C to stop and print a summary.
//
// REQUIRES: Node.js 18+

import WebSocket from 'ws';
import { appendFileSync, existsSync, writeFileSync } from 'fs';

const JUPITER_API_KEY = process.env.JUPITER_API_KEY;
const WS_ENDPOINT = process.env.SOLANA_WS_ENDPOINT || 'wss://api.mainnet-beta.solana.com';
const SOL_MINT = 'So11111111111111111111111111111111111111112';

// --- Tunable parameters ---
const GAP_CHECK_SIZE_SOL = 0.1;          // trade size used to test each detected gap
const MIN_POOL_LIQUIDITY_USD = 2_000;    // ignore pools too thin to be reliably tradeable
const MAX_POOLS_PER_MINT = 4;            // cap pools per token (some tokens have 20-30+ pools)
const TOP_TRADED_INTERVAL = '5m';        // Jupiter Tokens API window: '5m' | '1h' | '6h' | '24h'
const TOP_TRADED_LIMIT = 30;             // candidates pulled per refresh
const REFRESH_INTERVAL_MS = 5 * 60_000;  // watchlist refresh cadence
const MAX_TRACKED_MINTS = 15;            // cap on concurrently-tracked tokens (keeps total pool count reasonable for a public RPC)
const DEBOUNCE_MS = 3000;                // minimum gap between re-checking the same token
const MIN_GAP_BETWEEN_CHECKS_MS = 1200;  // pacing between consecutive Jupiter API calls (rate-limit safety)
const MAX_QUEUE_WAIT_MS = 5000;          // drop a queued check if it's waited longer than this (stale, no longer representative of "real-time")
const MAX_QUEUE_LENGTH = 8;              // cap on pending checks; new events are dropped once the queue is full

const LOG_FILE = './gap_events.csv';
if (!existsSync(LOG_FILE)) {
  writeFileSync(LOG_FILE, 'timestamp,symbol,mint,triggerType,netProfitSol,profitable,msSinceEvent\n');
}

const trackedMints = new Set();
const mintLastSeenInTopTraded = new Map();
const poolToMint = new Map();               // poolAddress -> { mint, symbol }
const subscriptionIdToPool = new Map();      // subscription id -> poolAddress
const symbolMap = new Map();
const events = [];
let jsonRpcId = 1;
let ws;

// ---------- Watchlist discovery ----------

async function fetchPoolsForMint(mint) {
  const url = `https://api.dexscreener.com/latest/dex/tokens/${mint}`;
  const res = await fetch(url);
  if (!res.ok) throw new Error(`DexScreener HTTP ${res.status}`);
  const data = await res.json();
  const pairs = data?.pairs ?? [];
  const symbol = pairs[0]?.baseToken?.symbol ?? mint.slice(0, 8);
  symbolMap.set(mint, symbol);
  return pairs
    .filter(p => p.liquidity?.usd >= MIN_POOL_LIQUIDITY_USD)
    .sort((a, b) => (b.liquidity?.usd ?? 0) - (a.liquidity?.usd ?? 0))
    .slice(0, MAX_POOLS_PER_MINT)
    .map(p => p.pairAddress)
    .filter(Boolean);
}

async function fetchTopTraded() {
  if (!JUPITER_API_KEY) throw new Error('JUPITER_API_KEY environment variable is not set');
  const url = `https://api.jup.ag/tokens/v2/toptraded/${TOP_TRADED_INTERVAL}?limit=${TOP_TRADED_LIMIT}`;
  const res = await fetch(url, { headers: { 'x-api-key': JUPITER_API_KEY } });
  if (!res.ok) throw new Error(`Jupiter Tokens API HTTP ${res.status}`);
  const data = await res.json();
  return (Array.isArray(data) ? data : []).map(t => t.id).filter(Boolean);
}

// Subscribes a single pool address on the WebSocket connection. Called
// both when the connection first opens, and later when a new pool is
// discovered by refreshWatchlist() while the connection is already live.
function subscribeToPool(poolAddress) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return; // connection not ready yet; will be subscribed on 'open'
  const id = jsonRpcId++;
  ws.send(JSON.stringify({
    jsonrpc: '2.0', id, method: 'logsSubscribe',
    params: [{ mentions: [poolAddress] }, { commitment: 'confirmed' }],
  }));
  subscriptionIdToPool.set(`pending_${id}`, poolAddress);
}

async function refreshWatchlist() {
  console.log(`\n[${new Date().toLocaleTimeString()}] Refreshing watchlist from Jupiter Top Traded (${TOP_TRADED_INTERVAL})...`);
  let candidates;
  try {
    candidates = await fetchTopTraded();
  } catch (err) {
    console.log(`  Failed to fetch top-traded list: ${err.message}`);
    return;
  }

  const now = Date.now();
  let added = 0;

  for (const mint of candidates) {
    if (mint === SOL_MINT) continue;
    mintLastSeenInTopTraded.set(mint, now); // mark as "still active" even for already-tracked mints

    if (trackedMints.has(mint)) continue;
    if (trackedMints.size >= MAX_TRACKED_MINTS) break; // full; eviction happens below before we can add more

    try {
      const pools = await fetchPoolsForMint(mint);
      if (pools.length >= 2) {
        trackedMints.add(mint);
        for (const poolAddress of pools) {
          poolToMint.set(poolAddress, { mint, symbol: symbolMap.get(mint) });
          subscribeToPool(poolAddress);
        }
        console.log(`  + Added: ${symbolMap.get(mint)} (${pools.length} pools)`);
        added++;
      }
    } catch { /* skip tokens that fail to resolve */ }
    await new Promise(r => setTimeout(r, 300));
  }

  // Evict the tokens that haven't appeared in "top traded" the longest,
  // if we're over the cap.
  if (trackedMints.size > MAX_TRACKED_MINTS) {
    const sorted = [...trackedMints].sort((a, b) => (mintLastSeenInTopTraded.get(a) ?? 0) - (mintLastSeenInTopTraded.get(b) ?? 0));
    const toEvict = sorted.slice(0, trackedMints.size - MAX_TRACKED_MINTS);
    for (const mint of toEvict) {
      trackedMints.delete(mint);
      for (const [poolAddress, info] of poolToMint) {
        if (info.mint === mint) poolToMint.delete(poolAddress);
      }
      console.log(`  - Removed (no longer in top-traded): ${symbolMap.get(mint)}`);
    }
  }

  console.log(`Refresh complete: ${added} new tokens. Currently tracking: ${trackedMints.size} mints, ${poolToMint.size} pools.\n`);
}

// ---------- Gap confirmation via Jupiter Quote API ----------

async function jupiterQuote(inputMint, outputMint, amountRaw, excludeDexes = null, retriesLeft = 2) {
  if (!JUPITER_API_KEY) throw new Error('JUPITER_API_KEY environment variable is not set');
  let url = `https://api.jup.ag/swap/v1/quote?inputMint=${inputMint}&outputMint=${outputMint}&amount=${amountRaw}&slippageBps=100`;
  if (excludeDexes) url += `&excludeDexes=${encodeURIComponent(excludeDexes)}`;
  const res = await fetch(url, { headers: { 'x-api-key': JUPITER_API_KEY } });
  if (res.status === 429 && retriesLeft > 0) {
    await new Promise(r => setTimeout(r, 3000));
    return jupiterQuote(inputMint, outputMint, amountRaw, excludeDexes, retriesLeft - 1);
  }
  if (!res.ok) throw new Error(`Jupiter HTTP ${res.status}`);
  return res.json();
}

function primaryDexLabel(quote) {
  return quote?.routePlan?.[0]?.swapInfo?.label ?? null;
}

// Buys via the best available route, then sells the same token amount
// forced through a DIFFERENT pool (excluding the one just used). If the
// two pools are priced differently enough to cover fees + price impact,
// this returns a positive number.
async function checkGapNow(mint) {
  const lamportsIn = Math.round(GAP_CHECK_SIZE_SOL * 1e9);
  const buyQuote = await jupiterQuote(SOL_MINT, mint, lamportsIn);
  const p1Dex = primaryDexLabel(buyQuote);
  const p1TokenOut = buyQuote?.outAmount;
  if (!p1Dex || !p1TokenOut) throw new Error('Initial quote failed');

  const sellQuote = await jupiterQuote(mint, SOL_MINT, p1TokenOut, p1Dex);
  const solOut = Number(sellQuote?.outAmount ?? 0) / 1e9;
  return solOut - GAP_CHECK_SIZE_SOL;
}

// ---------- Global queue: serializes all Jupiter calls, regardless of
// how many pools trigger activity at once, to stay within rate limits. ----------

const lastCheckTime = new Map(); // mint -> timestamp
let queueTail = Promise.resolve();
let queuedCount = 0;

function enqueueCheck(fn, eventTime) {
  if (queuedCount >= MAX_QUEUE_LENGTH) return; // queue full, drop immediately
  queuedCount++;
  queueTail = queueTail.then(async () => {
    const waitedMs = Date.now() - eventTime;
    if (waitedMs > MAX_QUEUE_WAIT_MS) {
      queuedCount--;
      return; // stale by the time it reached the front of the queue
    }
    try { await fn(); } catch { /* handled inside fn */ }
    queuedCount--;
    await new Promise(r => setTimeout(r, MIN_GAP_BETWEEN_CHECKS_MS));
  });
  return queueTail;
}

async function handlePoolActivity(poolAddress, triggerType) {
  const info = poolToMint.get(poolAddress);
  if (!info) return;
  const { mint, symbol } = info;

  const now = Date.now();
  const last = lastCheckTime.get(mint) ?? 0;
  if (now - last < DEBOUNCE_MS) return;
  lastCheckTime.set(mint, now);

  const eventTime = now;
  enqueueCheck(async () => {
    try {
      const netProfitSol = await checkGapNow(mint);
      const msSinceEvent = Date.now() - eventTime;
      const profitable = netProfitSol > 0;
      events.push({ timestamp: eventTime, symbol, mint, triggerType, netProfitSol, profitable, msSinceEvent });
      appendFileSync(LOG_FILE, `${eventTime},${symbol},${mint},${triggerType},${netProfitSol.toFixed(6)},${profitable},${msSinceEvent}\n`);

      const timeStr = new Date(eventTime).toLocaleTimeString();
      if (profitable) {
        console.log(`\n[GAP FOUND] ${symbol}: +${netProfitSol.toFixed(5)} SOL net (confirmed ${msSinceEvent}ms after pool activity was detected)`);
      } else {
        console.log(`  ${symbol}: pool activity detected -> gap check: ${netProfitSol.toFixed(5)} SOL (not profitable, ${msSinceEvent}ms)`);
      }
    } catch (err) {
      console.log(`  ${symbol}: gap check failed -- ${err.message}`);
    }
  }, eventTime);
}

// ---------- WebSocket connection ----------

function connectWebSocket() {
  console.log(`Connecting to ${WS_ENDPOINT}...`);
  const socket = new WebSocket(WS_ENDPOINT);

  socket.on('open', () => {
    console.log('Connected. Subscribing to tracked pools (paced to avoid rate limits)...\n');
    const pools = [...poolToMint.keys()];
    let i = 0;
    const subscribeNext = () => {
      if (i >= pools.length || socket.readyState !== WebSocket.OPEN) return;
      const poolAddress = pools[i++];
      const id = jsonRpcId++;
      socket.send(JSON.stringify({
        jsonrpc: '2.0', id, method: 'logsSubscribe',
        params: [{ mentions: [poolAddress] }, { commitment: 'confirmed' }],
      }));
      subscriptionIdToPool.set(`pending_${id}`, poolAddress);
      setTimeout(subscribeNext, 100);
    };
    subscribeNext();
  });

  socket.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.id && msg.result !== undefined && subscriptionIdToPool.has(`pending_${msg.id}`)) {
      const poolAddress = subscriptionIdToPool.get(`pending_${msg.id}`);
      subscriptionIdToPool.delete(`pending_${msg.id}`);
      subscriptionIdToPool.set(msg.result, poolAddress);
      return;
    }

    if (msg.method === 'logsNotification') {
      const subId = msg.params?.subscription;
      const poolAddress = subscriptionIdToPool.get(subId);
      if (poolAddress) handlePoolActivity(poolAddress, 'logsSubscribe');
    }
  });

  socket.on('error', (err) => {
    console.log(`WebSocket error: ${err.message}`);
  });

  socket.on('close', () => {
    console.log('WebSocket disconnected -- reconnecting in 5s...');
    setTimeout(() => { ws = connectWebSocket(); }, 5000);
  });

  const pingInterval = setInterval(() => {
    if (socket.readyState === WebSocket.OPEN) socket.ping();
  }, 20_000);
  socket.on('close', () => clearInterval(pingInterval));

  return socket;
}

function printSummary() {
  console.log('\n\n========== SUMMARY ==========\n');
  console.log(`Tokens tracked: ${trackedMints.size}, pools subscribed: ${poolToMint.size}`);
  console.log(`Pool activity -> gap checks performed: ${events.length}`);
  const profitable = events.filter(e => e.profitable);
  console.log(`Profitable (confirmed via live Jupiter quotes): ${profitable.length} (${events.length ? (profitable.length / events.length * 100).toFixed(1) : 0}%)`);
  if (events.length > 0) {
    const avgMs = events.reduce((s, e) => s + e.msSinceEvent, 0) / events.length;
    console.log(`Average time from on-chain activity to confirmed result: ${avgMs.toFixed(0)}ms`);
  }
  console.log(`\nRaw data: ${LOG_FILE}`);
}

console.log('=== Solana Cross-DEX Arbitrage Scanner ===');
console.log(`Watchlist refreshes every ${REFRESH_INTERVAL_MS / 60000} min from Jupiter Top Traded (${TOP_TRADED_INTERVAL}), tracking up to ${MAX_TRACKED_MINTS} tokens.`);
console.log('Pure monitoring / quote simulation -- never sends a transaction or touches a wallet.\n');

process.on('SIGINT', () => {
  if (ws) ws.close();
  printSummary();
  process.exit(0);
});

(async () => {
  await refreshWatchlist();
  if (poolToMint.size === 0) {
    console.log('No pools found from the top-traded list. Try again shortly, or check your connection.');
    process.exit(1);
  }
  ws = connectWebSocket();
  setInterval(refreshWatchlist, REFRESH_INTERVAL_MS);
})();
