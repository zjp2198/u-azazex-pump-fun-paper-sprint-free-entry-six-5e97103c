# Strategy: late-entry runner

## What the dev window taught us

The frozen dev window (Nov 2–3 2026, 1222 coins, 35 completers) says the
money is in the few **slow completers**, and they can only be recognised
after they have already run:

- Only 35 of 1222 coins complete, all at ~14.6x their first-trade price.
  28 of the 35 complete within 0–2 slots — untradable at 2-slot latency.
  The tradeable money is the ~7 slow completers (up to 2205 slots).
- No early feature predicts a 2x+ coin much above base rate; flat
  reserve-crossing entries are negative-EV at every threshold.
- Completers hold their gains: 86% never fall back below 1.5x after
  reaching 2x. By contrast, 93.5% of non-completers that reach 2x crash
  below entry.
- A coin at 3x its first-trade price is a proven runner: 41 coins get
  there, 7 of them complete. A coin that then doubles again is a
  near-certain completer.

## Rules (`main.py`)

1. **Enter late, and only on proof.** A coin qualifies only once its
   price is ≥ 3x its first-trade price, with fresh momentum over the
   last 24 slots: ≥ 3 buy trades, ≥ 3 distinct non-creator buyers, net
   inflow ≥ 0.25 SOL, net inflow in the last 12 slots positive, and the
   price within 15% of the 24-slot high. Real reserve at entry must be
   1–50 SOL; age at most 20000 slots. One ride per coin, max 5 runner
   positions, max 6 SOL at cost, 120-slot cooldown after an exit.
2. **Probe small, add big.** First buy is a 0.05 SOL probe. Once the
   price doubles from entry (6x first trade) the coin has confirmed
   itself: buy the most the curve allows (1% of real reserve per batch)
   up to 2.5 SOL invested, while the price and the real reserve are both
   at or above the last buy and the position is not under water.
3. **Ratchet exits, no take-profit.** When the price reaches 2x / 3x /
   5x / 8x of entry, the exit floor rises to 1.75x / 2.75x / 4.5x /
   6.5x of entry. A completer rides its floor up; a pump-and-dump falls
   through its floor and is sold there, usually still in profit. Hard
   stop at 0.7x entry. Dead-coin exit after 300 slots with no trade.
   No fixed take-profit and no trailing stop: both cut the winners that
   pay for everything.
4. **Guardrail pacing.** The run must end with ≥ 20 coins holding a
   round trip of ≥ 0.01 SOL. The runner normally trades 70+ coins, so
   this is only a safety net: 0.02 SOL probes on actively traded coins
   when fills/coins lag the time pace, sold as soon as the buy lands.
5. **Determinism.** Pure stdlib, no clock, no randomness, no I/O besides
   stdin/stdout. Every iteration over a set is sorted first, so the same
   batches always produce the same replies byte for byte (verified:
   identical results under `PYTHONHASHSEED=1` and `99`).

## Dead ends measured on the same simulator

- v1 momentum scalper (0.15 SOL stakes, fade/dev-sold exits): −2.11 SOL.
- Milestone pyramid: −5.05 SOL (max drawdown 0.58).
- Continuous max-buying: −9.94 SOL (drawdown 0.995; cash starvation —
  sells could not pay tx fees; fixed with a 0.05 SOL cash reserve).
- Sweeps that mattered: entry 3x ≫ 2.5x (−1.80); confirm at once ≫
  confirm after 100 slots (+0.24); probe 0.05 > 0.10; hard stop 0.7x >
  0.5x / 0.8x.

## Simulated results (offline replay of the kit dev data)

| | |
|---|---|
| Net PnL | **+2.65 SOL** (pilot seed; +2.82 SOL under this competition's own seed) |
| Max drawdown | 0.373 (guardrail max 0.50) |
| Fills / coins / round trips | 347 / 107 / 156 |
| Wins | 15 (avg +0.47 SOL); avg loss −0.031 SOL |
| Best coins | +1.81 / +1.63 / +1.55 SOL |
| Halves | −2.71 / +5.36 SOL |

Dev PnL > 0 satisfies the `dev_profitable` gate to race the final. The
final window is fresh 6h data collected after entries close — dev PnL is
a proxy, not a promise.
