# Solana Cross-DEX Arbitrage Scanner

A real-time monitoring tool that detects price discrepancies for the same
token across different liquidity pools on Solana, and confirms whether
each discrepancy is large enough to be profitable after AMM fees and
price impact — using live quotes, not cached/stale price data.

## Why this exists

When a token's liquidity is spread across multiple pools (common right
after a token "graduates" from a bonding curve to a standard AMM, or for
any token with organic multi-DEX listings), those pools don't always
stay perfectly in sync. Momentary price gaps appear and are usually
closed within seconds by arbitrage bots.

This project started as a research question: **using only free, publicly
available infrastructure (no paid Geyser/gRPC node), how often can we
detect and confirm a real, executable arbitrage opportunity in near
real-time?**

## How it works

**1. Watchlist discovery.** Every 5 minutes, the scanner pulls the
current "Top Traded" token list from Jupiter's Tokens API, so the
watchlist stays fresh instead of relying on a static, aging list. For
each candidate, it looks up liquidity pools via DexScreener and keeps
tokens with 2 or more pools above a minimum liquidity threshold.

**2. Real-time detection.** Instead of polling REST APIs on a fixed
interval — which is always a step behind — the scanner subscribes via
WebSocket (`logsSubscribe`) to each pool's address. The moment any
transaction touches a tracked pool, a notification is pushed instantly,
with no polling delay.

**3. Gap confirmation.** On each notification, the scanner queries
Jupiter's Quote API twice: once routing a buy through the token's best
pool, once routing the matching sell through a *different* pool (via
`excludeDexes`). Because Jupiter's quotes already price in AMM fees and
slippage, a positive net result here reflects a real, executable
opportunity at that exact moment — not a stale price difference from a
cached data source.

## What this is *not*

This is a **monitoring and research tool**, not a trading bot. It never
constructs, signs, or broadcasts a transaction, and it never touches a
wallet or private key. It only requests read-only price quotes.

## Setup

```bash
npm install
export JUPITER_API_KEY=your_key_here   # free, from https://portal.jup.ag
node index.js
```

Let it run for a while, then press `Ctrl+C` to stop and print a summary.
Every detected event is also logged to `gap_events.csv` for further
analysis.

### Optional environment variables

| Variable             | Default                              | Description                          |
|-----------------------|---------------------------------------|---------------------------------------|
| `JUPITER_API_KEY`    | *(required)*                          | Jupiter API key                       |
| `SOLANA_WS_ENDPOINT` | `wss://api.mainnet-beta.solana.com`  | Solana WebSocket RPC endpoint         |

Swapping `SOLANA_WS_ENDPOINT` for a paid Geyser/Yellowstone gRPC-backed
WebSocket provider is a natural next step — see [Findings](#findings) below.

## Findings from testing

This is shared for transparency, since the point of the project was as
much to *answer the research question* as to ship working code:

- Over a multi-hour test window using REST polling (no WebSocket), only
  **~1.6%** of detected candidate gaps were confirmable as genuinely
  profitable via live Jupiter quotes — most apparent "gaps" from cached
  sources (like DexScreener) turned out to be stale data rather than
  real opportunities.
- Cross-referencing against a wallet address with an observed history
  of successful atomic cross-pool arbitrage transactions showed that,
  in most cases, by the time this scanner (running on free, public
  infrastructure) detected pool activity and confirmed a gap, it had
  already closed — often within single-digit seconds of the originating
  transaction.
- Switching from REST polling to WebSocket push notifications measurably
  reduced detection latency (from several seconds down to ~100-300ms in
  typical cases), but request-rate limits on free-tier APIs remain the
  binding constraint on how many opportunities can be checked per
  second.

**Conclusion:** the underlying opportunity is real (confirmed via
on-chain wallet analysis), but capturing it consistently requires
lower-latency infrastructure (a dedicated Geyser/gRPC data stream)
rather than free, shared, public RPC endpoints. This tool is built to
be a drop-in foundation for that upgrade path — the detection and
confirmation logic doesn't change, only the data source feeding it.

## Architecture notes

- **Auto-refreshing watchlist with eviction**: tokens that fall out of
  the "top traded" ranking are automatically dropped to make room for
  newer, more active ones, keeping the tracked pool count bounded.
- **Global request queue**: all Jupiter API calls (regardless of which
  pool triggered them) are serialized through a single queue with
  built-in pacing, to stay within API rate limits even when many pools
  are active simultaneously. Stale queue entries (waited too long) are
  dropped rather than processed late, so reported latency numbers stay
  representative of real-time performance.
- **Per-mint debouncing**: repeated activity on the same pool within a
  short window doesn't trigger redundant checks.
- **Automatic WebSocket reconnection** with correct handling of the
  active connection reference (a common bug source when reconnect
  logic doesn't update outer-scope state correctly).

## Requirements

- Node.js 18+
- A free [Jupiter API key](https://portal.jup.ag)

## License

MIT
