#!/usr/bin/env python3
"""Pump.fun paper-trading bot for the agent-fun/replay/v2 harness.

Reads the replay protocol on stdin (hello / batch / done) and answers each
batch with one reply line of orders. Pure standard library, no files, no
clock, no randomness: every set iteration is sorted first, so the same
batches always produce the same replies byte for byte.

Strategy: "late-entry runner"
------------------------------
Measured on the frozen dev window (Nov 2-3 2026, 1222 coins, 35
completers): only 35 coins complete, all at ~14.6x their first-trade
price, and 28 of them complete within 0-2 slots -- untradable at 2-slot
latency. The money sits in the handful of slow completers, and they can
only be recognised AFTER they have already run. Concretely:

* A coin at 3x its first-trade price is a proven runner (41 coins get
  there; 7 complete). A coin that then doubles again is a near-certain
  completer. So enter LATE: only at >= 3x first-trade price, with fresh
  momentum (several distinct buyers, net inflow, price near the window
  high). Probing everything early bleeds ~0.008 SOL per coin over 700
  coins; entering at 3x cuts the field to ~77 coins.
* Probe with 0.05 SOL. Once the price doubles from entry (6x first
  trade), the coin has confirmed itself: add the most the curve allows
  (1% of real reserve per batch) up to 2.5 SOL invested. The adds are
  what turn a 7-10x runner into several SOL of profit.
* Exit on ratchet floors, never on a fixed take-profit: when the price
  reaches 2x / 3x / 5x / 8x of entry, the exit floor rises to 1.75x /
  2.75x / 4.5x / 6.5x of entry. Completers hold their gains (86% never
  fall back below 1.5x after reaching 2x); pump-and-dumps crash through
  their floor and are sold there, usually still in profit. Hard stop at
  0.7x entry; dead-coin exit after 300 slots with no trade.
* Guardrail pacing: the run must end with >= 20 coins holding a round
  trip of >= 0.01 SOL. The runner normally trades 70+ coins, so this is
  only a safety net -- small 0.02 SOL probes on actively traded coins
  when fills/coins lag the time pace, sold as soon as the buy lands.

All money is integer lamports. Prices are float ratios of the virtual
reserves (vq / vt) used only for comparisons, so the run stays
deterministic.
"""

import json
import sys

LAMPORTS = 1_000_000_000
BPS = 10_000

# --------------------------------------------------------------------------
# Tunable parameters (swept on the dev window; see STRATEGY.md).
# --------------------------------------------------------------------------
CFG = {
    # Entry signal: a proven runner, still moving.
    "lookback": 24,            # slots of tape used for the momentum check
    "min_net_inflow": 250_000_000,   # net buys minus sells over the lookback
    "min_buys": 3,             # buy trades in the lookback
    "min_buyers": 3,           # distinct non-creator buyers in the lookback
    "near_high_bps": 8500,     # price within 15% of the lookback high
    "entry_mult_bps": 30000,   # price must be >= 3x the first-trade price
    "min_reserve_sol": 1.0,    # real SOL reserve at entry, lower bound
    "max_reserve_sol": 50.0,   # real SOL reserve at entry, upper bound
    "min_age": 0,              # youngest age (slots since CreateEvent)
    "max_age": 20000,          # oldest age at which a first buy may start
    "max_creator_buy": 10 ** 15,  # creator's launch buy, at most
    # Sizing.
    "max_stake": 2_500_000_000,      # most SOL invested in one coin
    "probe": 50_000_000,             # first tranche (0.05 SOL)
    "min_buy": 10_000_000,           # smallest buy worth a tx fee (0.01 SOL)
    "buy_slippage_bps": 5000,
    "cash_floor": 50_000_000,        # never spend below this: sells still
    # need cash for their tx fee, and a bot with no cash cannot exit
    # Exits: ratchet floors as (milestone, floor) multiples of entry price.
    "floors": ((20000, 17500), (30000, 27500),
               (50000, 45000), (80000, 65000)),
    "hard_stop_bps": 7000,     # sell everything below 0.7x entry price
    "idle_slots": 300,         # dead-coin exit: no trade for this long
    "cooldown": 120,           # wait after an exit before re-entering a coin
    "one_ride": True,          # at most one ride per coin over the run
    "max_runners": 5,          # most runner positions open at once
    "max_exposure": 6_000_000_000,   # most SOL at cost across positions
    # Guardrail pacing (see module docstring).
    "pace_target_coins": 25,
    "pace_target_fills": 200,
    "pace_window_seconds": 21_600,   # the final window is 6 hours
    "pace_probe": 20_000_000,
}


def ceil_div(a, b):
    return -(-a // b)


# --------------------------------------------------------------------------
# Replay state: curves and account, kept current from hello + each batch.
# --------------------------------------------------------------------------
class Curve:
    __slots__ = ("mint", "created_slot", "vq", "vt", "rq", "rt",
                 "reserves_slot", "trades", "complete",
                 "fee_bps", "creator_bps")

    def __init__(self, mint, created_slot, slot):
        self.mint = mint
        self.created_slot = created_slot
        self.vq = 0
        self.vt = 0
        self.rq = 0
        self.rt = 0
        self.reserves_slot = slot
        self.trades = 0
        self.complete = False
        self.fee_bps = 95
        self.creator_bps = 30

    def price(self):
        return self.vq / self.vt if self.vt > 0 else 0.0


class Replay:
    """Account + curves, updated from each batch the harness sends."""

    def __init__(self, hello):
        self.hello = hello
        self.seq = -1
        self.slot = -1
        self.cash = int(hello["capital"]["lamports"])
        self.positions = {}   # mint -> {"tokens": int, "cost": int}
        self.curves = {}      # mint -> Curve
        self.pending = {}     # client_id -> order dict, in send order
        self._seen_ids = set()
        self._next_id = 1

    def tx_fee(self):
        fees = self.hello["fees"]
        return int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])

    def new_id(self):
        while True:
            cid = "o%d" % self._next_id
            self._next_id += 1
            if cid not in self._seen_ids:
                self._seen_ids.add(cid)
                return cid

    def max_buy_lamports(self, mint):
        curve = self.curves.get(mint)
        if curve is None or curve.complete:
            return 0
        cap = self.hello["caps"]["max_order_bps_of_real_reserve"]
        return curve.rq * cap // BPS

    def open_slots_used(self):
        mints = set(self.positions)
        for order in self.pending.values():
            if order["side"] == "buy":
                mints.add(order["mint"])
        return len(mints)

    def spendable(self):
        """Cash left after reserving the tx fee + quote of every pending order."""
        fee = self.tx_fee()
        free = self.cash
        for order in self.pending.values():
            free -= fee
            if order["side"] == "buy":
                free -= int(order["quote_lamports"])
        return free

    def apply_batch(self, batch):
        self.seq = batch["seq"]
        self.slot = batch["slot"]
        for fill in batch["fills"]:
            self.pending.pop(fill["client_id"], None)
        self.cash = int(batch["account"]["cash_lamports"])
        self.positions = {}
        for p in batch["account"]["positions"]:
            tokens = int(p["token_amount"])
            if tokens > 0:
                self.positions[p["mint"]] = {
                    "tokens": tokens, "cost": int(p["cost_lamports"])}
        for mark in batch["marks"]:
            curve = self.curves.get(mark["mint"])
            if curve is not None and int(mark["slot"]) < curve.reserves_slot:
                continue
            if curve is None:
                curve = Curve(mark["mint"], None, int(mark["slot"]))
                self.curves[mark["mint"]] = curve
            curve.vq = int(mark["virtual_quote_reserves"])
            curve.vt = int(mark["virtual_token_reserves"])
            curve.rq = int(mark["real_quote_reserves"])
            curve.rt = int(mark["real_token_reserves"])
            curve.reserves_slot = int(mark["slot"])
        for event in batch["events"]:
            if event["event"] == "CreateEvent":
                curve = Curve(event["mint"], event["slot"], event["slot"])
                curve.vq = int(event["virtual_quote_reserves"])
                curve.vt = int(event["virtual_token_reserves"])
                curve.rt = int(event["real_token_reserves"])
                curve.rq = 0
                self.curves[event["mint"]] = curve
            elif event["event"] == "TradeEvent":
                curve = self.curves.get(event["mint"])
                if curve is None:
                    curve = Curve(event["mint"], None, event["slot"])
                    self.curves[event["mint"]] = curve
                curve.vq = int(event["virtual_quote_reserves"])
                curve.vt = int(event["virtual_token_reserves"])
                curve.rq = int(event["real_quote_reserves"])
                curve.rt = int(event["real_token_reserves"])
                curve.reserves_slot = event["slot"]
                curve.trades += 1
                curve.fee_bps = int(event["fee_basis_points"])
                curve.creator_bps = int(event["creator_fee_basis_points"])
            else:  # CompleteEvent
                curve = self.curves.get(event["mint"])
                if curve is None:
                    curve = Curve(event["mint"], None, event["slot"])
                    self.curves[event["mint"]] = curve
                curve.complete = True

    def note_orders(self, orders):
        for order in orders:
            self.pending[order["client_id"]] = order


# --------------------------------------------------------------------------
# Curve math (mirrors the program's sell math, floor division).
# --------------------------------------------------------------------------
def sell_proceeds(tokens, curve, tx_fee):
    """Lamports a sell of `tokens` pays, after curve fees and one tx fee."""
    if tokens <= 0 or curve.vt <= 0:
        return 0
    quote = tokens * curve.vq // (curve.vt + tokens)
    if quote > curve.rq:
        quote = curve.rq
    fee = (ceil_div(quote * curve.fee_bps, BPS)
           + ceil_div(quote * curve.creator_bps, BPS))
    return quote - fee - tx_fee


def chunked_sell(tokens, curve, share_bps=9500):
    """Most tokens sellable in one order without the payout exceeding the
    curve's real quote reserves (a bigger sell is rejected). Selling in
    chunks recovers value a whole-position sell could not."""
    if tokens <= 0 or curve.vt <= 0 or curve.rq <= 0:
        return tokens
    cap_quote = curve.rq * share_bps // BPS
    denom = curve.vq - cap_quote
    if denom <= 0:
        return tokens
    most = cap_quote * curve.vt // denom
    return tokens if most >= tokens else max(most, 0)


def sell_order(state, mint, tokens, curve):
    """A sell order for the largest chunk of `tokens` this curve accepts,
    or None when nothing sellable is there."""
    amount = chunked_sell(tokens, curve)
    if amount <= 0:
        return None
    return {"side": "sell", "mint": mint,
            "token_amount": str(amount),
            "max_slippage_bps": 10000,
            "client_id": state.new_id()}


# --------------------------------------------------------------------------
# Strategy: tape per coin + one ride state per held coin.
# --------------------------------------------------------------------------
class Tape:
    __slots__ = ("created", "creator", "trades", "rides", "last_exit",
                 "last_trade_slot", "first_price", "creator_buy",
                 "creator_sold", "buyers")

    def __init__(self, creator=None):
        self.created = None        # slot of CreateEvent
        self.creator = creator
        self.trades = []           # (slot, is_buy, sol, user, price)
        self.rides = 0             # entries taken on this coin
        self.last_exit = -10 ** 12
        self.last_trade_slot = -10 ** 12
        self.first_price = None    # price of the coin's first trade
        self.creator_buy = 0       # creator buys in the create slot
        self.creator_sold = False
        self.buyers = set()        # distinct non-creator buyers, ever


class Ride:
    __slots__ = ("opened", "peak_bps", "floor_bps", "invested", "exiting",
                 "filled", "entry_price", "last_add_price", "last_add_rq",
                 "last_value", "hit2_slot", "confirmed")

    def __init__(self, opened, invested, price, rq):
        self.opened = opened
        self.peak_bps = 10000      # peak price as a multiple of entry
        self.floor_bps = 0         # ratchet floor, multiple of entry
        self.invested = invested
        self.exiting = False
        self.filled = False
        self.entry_price = price
        self.last_add_price = price
        self.last_add_rq = rq
        self.last_value = 0
        self.hit2_slot = None      # slot the price first hit 2x entry
        self.confirmed = False


class Strategy:
    def __init__(self, cfg=None):
        self.cfg = dict(CFG)
        if cfg:
            self.cfg.update(cfg)
        self.tapes = {}
        self.rides = {}
        self.paces = {}            # mint -> True once its pace sell was sent
        self.my_fills = 0
        self.my_coins = set()
        self.adds = 0              # diagnostics: pyramid adds sent
        self.first_time = None
        self.last_time = None
        self.exit_reasons = {}     # diagnostics only; never affects orders

    # -- tape upkeep -------------------------------------------------------
    def tape_of(self, mint, creator=None):
        tape = self.tapes.get(mint)
        if tape is None:
            tape = Tape(creator)
            self.tapes[mint] = tape
        return tape

    def read_events(self, batch):
        for event in batch["events"]:
            block_time = event.get("block_time")
            if block_time is not None:
                if self.first_time is None:
                    self.first_time = block_time
                if self.last_time is None or block_time > self.last_time:
                    self.last_time = block_time
            if event["event"] == "CreateEvent":
                tape = self.tape_of(event["mint"], event["creator"])
                tape.created = event["slot"]
                tape.creator = event["creator"]
            elif event["event"] == "TradeEvent":
                tape = self.tape_of(event["mint"])
                if tape.creator is None:
                    tape.creator = event["creator"]
                tape.last_trade_slot = event["slot"]
                sol = int(event["sol_amount"])
                price = (int(event["virtual_quote_reserves"])
                         / int(event["virtual_token_reserves"]))
                if tape.first_price is None:
                    tape.first_price = price
                tape.trades.append((event["slot"], bool(event["is_buy"]), sol,
                                    event["user"], price))
                if event["is_buy"]:
                    if (event["user"] == tape.creator
                            and event["slot"] == tape.created):
                        tape.creator_buy += sol
                    elif event["user"] != tape.creator:
                        tape.buyers.add(event["user"])
                elif event["user"] == tape.creator:
                    tape.creator_sold = True
            else:  # CompleteEvent
                tape = self.tapes.get(event["mint"])
                if tape is not None and self.cfg["one_ride"]:
                    tape.rides = 1  # never re-enter a completed coin

    def trim_tape(self, mint, now):
        tape = self.tapes[mint]
        keep = self.cfg["lookback"] + 5
        cut = 0
        total = len(tape.trades)
        while cut < total and tape.trades[cut][0] <= now - keep:
            cut += 1
        if cut:
            del tape.trades[:cut]

    # -- entry signal ------------------------------------------------------
    def entry_ok(self, tape, now, rq_lamports, price):
        cfg = self.cfg
        reserve_sol = rq_lamports / LAMPORTS
        if reserve_sol < cfg["min_reserve_sol"]:
            return False
        if reserve_sol > cfg["max_reserve_sol"]:
            return False
        if tape.created is None:
            return False
        age = now - tape.created
        if age < cfg["min_age"] or age > cfg["max_age"]:
            return False
        if tape.first_price is None or tape.first_price <= 0:
            return False
        # The 3x test: a proven runner, not a fresh launch.
        if price * BPS < tape.first_price * cfg["entry_mult_bps"]:
            return False
        if tape.creator_buy > cfg["max_creator_buy"]:
            return False
        start = now - cfg["lookback"]
        buy_sol = 0
        sell_sol = 0
        buys = 0
        recent_net = 0
        high = 0.0
        last = 0.0
        buyers = set()
        for (slot, is_buy, sol, user, trade_price) in tape.trades:
            if slot <= start:
                continue
            signed = sol if is_buy else -sol
            if slot > now - cfg["lookback"] // 2:
                recent_net += signed
            if is_buy:
                buy_sol += sol
                buys += 1
                if user != tape.creator:
                    buyers.add(user)
            else:
                sell_sol += sol
            if trade_price > high:
                high = trade_price
            last = trade_price
        if buys < cfg["min_buys"]:
            return False
        if len(buyers) < cfg["min_buyers"]:
            return False
        if buy_sol - sell_sol < cfg["min_net_inflow"]:
            return False
        if recent_net <= 0:
            return False
        if last <= 0 or last < high * cfg["near_high_bps"] / BPS:
            return False
        return True

    # -- one batch ---------------------------------------------------------
    def on_batch(self, state, batch):
        cfg = self.cfg
        now = batch["slot"]
        self.read_events(batch)
        for fill in batch["fills"]:
            if fill["status"] == "filled" and not fill["client_id"].startswith("_"):
                self.my_fills += 1
                self.my_coins.add(fill["mint"])
        traded = set()
        for event in batch["events"]:
            if event["event"] == "TradeEvent":
                traded.add(event["mint"])
        for mint in traded:
            self.trim_tape(mint, now)

        orders = []
        cap = state.hello["caps"]["max_orders_per_batch"]
        tx = state.tx_fee()
        pending_sides = {}
        for order in state.pending.values():
            pending_sides.setdefault(order["mint"], []).append(order["side"])

        # 1. Exits first: every held position is re-priced each batch.
        for mint, ride in list(self.rides.items()):
            pos = state.positions.get(mint)
            curve = state.curves.get(mint)
            if pos is None:
                if mint not in pending_sides:
                    self.rides.pop(mint, None)
                    tape = self.tapes.get(mint)
                    if tape is not None:
                        if ride.filled:
                            tape.last_exit = now
                        else:
                            tape.rides = max(0, tape.rides - 1)
                continue
            ride.filled = True
            if curve is None or curve.complete:
                continue
            ride.last_value = sell_proceeds(pos["tokens"], curve, tx)
            price = curve.price()
            if ride.entry_price > 0:
                mult_bps = int(price / ride.entry_price * BPS)
                if mult_bps > ride.peak_bps:
                    ride.peak_bps = mult_bps
                for (threshold, floor) in cfg["floors"]:
                    if mult_bps >= threshold and floor > ride.floor_bps:
                        ride.floor_bps = floor
                if ride.hit2_slot is None and mult_bps >= 20000:
                    ride.hit2_slot = now
                if (not ride.confirmed and ride.hit2_slot is not None
                        and mult_bps >= 15000):
                    ride.confirmed = True
            should_exit = ride.exiting
            reason = "pending"
            if not should_exit:
                tape = self.tapes.get(mint)
                if (ride.floor_bps > 0 and ride.entry_price > 0
                        and price * BPS < ride.entry_price * ride.floor_bps):
                    should_exit = True
                    reason = "ratchet"
                elif (ride.entry_price > 0
                        and price * BPS < ride.entry_price * cfg["hard_stop_bps"]):
                    should_exit = True
                    reason = "stop"
                elif (tape is not None
                        and now - tape.last_trade_slot > cfg["idle_slots"]):
                    should_exit = True
                    reason = "idle"
            if not should_exit:
                continue
            if reason != "pending":
                self.exit_reasons[reason] = self.exit_reasons.get(reason, 0) + 1
            ride.exiting = True
            if "sell" in pending_sides.get(mint, []):
                continue
            if len(orders) >= cap:
                break
            order = sell_order(state, mint, pos["tokens"], curve)
            if order is None:
                continue
            orders.append(order)

        # 2. Pace probes: sell the probe as soon as its buy has landed.
        for mint, selling in list(self.paces.items()):
            pos = state.positions.get(mint)
            curve = state.curves.get(mint)
            if pos is None:
                if mint not in pending_sides:
                    self.paces.pop(mint, None)
                continue
            if curve is None or curve.complete or mint in pending_sides:
                continue
            if len(orders) >= cap:
                break
            order = sell_order(state, mint, pos["tokens"], curve)
            if order is None:
                continue
            orders.append(order)
            if not selling:
                self.paces[mint] = True

        # 3. Entries and pyramid adds, only on coins that traded this batch.
        # Sorted iteration: a set's order is hash-randomised per process,
        # which would break the harness's byte-identical rerun.
        free = state.spendable()
        slots_left = (state.hello["caps"]["max_open_positions"]
                      - state.open_slots_used())
        runners_left = cfg["max_runners"] - len(self.rides)
        exposure = 0
        for mint, ride in self.rides.items():
            pos = state.positions.get(mint)
            exposure += max(ride.invested, pos["cost"] if pos else 0)
        for mint in sorted(traded):
            if len(orders) >= cap:
                break
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if mint in pending_sides or mint in self.paces:
                continue
            tape = self.tapes.get(mint)
            if tape is None:
                continue
            ride = self.rides.get(mint)
            price = curve.price()
            rq = curve.rq
            if ride is None:
                if slots_left <= 0 or runners_left <= 0:
                    continue
                if cfg["one_ride"] and tape.rides >= 1:
                    continue
                if now - tape.last_exit < cfg["cooldown"]:
                    continue
                if not self.entry_ok(tape, now, rq, price):
                    continue
                want = cfg["probe"]
            else:
                if ride.exiting or not ride.filled:
                    continue
                if not ride.confirmed:
                    continue
                if ride.invested >= cfg["max_stake"]:
                    continue
                pos = state.positions.get(mint)
                if pos is None:
                    continue
                # Add into a confirmed runner while it is still climbing:
                # price and real reserve both at or above the last buy.
                # The amount is the curve's per-batch max (1% of real
                # reserve), so size grows with the coin.
                if price < ride.last_add_price:
                    continue
                if rq < ride.last_add_rq:
                    continue
                if ride.last_value < pos["cost"]:
                    continue
                want = cfg["max_stake"] - ride.invested
            room = state.max_buy_lamports(mint)
            amount = min(room, want, cfg["max_exposure"] - exposure,
                         free - tx - cfg["cash_floor"])
            if amount > free - tx:
                amount = free - tx
            if amount < cfg["min_buy"]:
                continue
            orders.append({"side": "buy", "mint": mint,
                           "quote_lamports": str(amount),
                           "max_slippage_bps": cfg["buy_slippage_bps"],
                           "client_id": state.new_id()})
            free -= amount + tx
            exposure += amount
            if ride is None:
                self.rides[mint] = Ride(now, amount, price, rq)
                tape.rides += 1
                slots_left -= 1
                runners_left -= 1
            else:
                ride.invested += amount
                self.adds += 1
                ride.last_add_price = price
                ride.last_add_rq = rq

        # 4. Guardrail pacing: open a probe when fills or coins lag the pace.
        if (len(self.paces) < 1 and slots_left > 0
                and self.first_time is not None and self.last_time is not None):
            pace = min(1.0, (self.last_time - self.first_time)
                       / cfg["pace_window_seconds"])
            need_coins = len(self.my_coins) < int(cfg["pace_target_coins"] * pace + 0.999)
            need_fills = self.my_fills < int(cfg["pace_target_fills"] * pace + 0.999)
            if need_coins or need_fills:
                cap_bps = state.hello["caps"]["max_order_bps_of_real_reserve"]
                min_rq = cfg["pace_probe"] * BPS // cap_bps
                for mint in sorted(traded):
                    if len(orders) >= cap or len(self.paces) >= 1:
                        break
                    if (mint in self.rides or mint in self.paces
                            or mint in pending_sides
                            or mint in state.positions):
                        continue
                    if need_coins and not need_fills and mint in self.my_coins:
                        continue
                    curve = state.curves.get(mint)
                    if curve is None or curve.complete:
                        continue
                    if curve.rq < min_rq * 3 // 2:
                        continue
                    if free - cfg["pace_probe"] - 2 * tx < cfg["cash_floor"]:
                        break
                    orders.append({"side": "buy", "mint": mint,
                                   "quote_lamports": str(cfg["pace_probe"]),
                                   "max_slippage_bps": cfg["buy_slippage_bps"],
                                   "client_id": state.new_id()})
                    self.paces[mint] = False
                    free -= cfg["pace_probe"] + tx
        return orders


# --------------------------------------------------------------------------
# Wire loop.
# --------------------------------------------------------------------------
def main():
    strategy = Strategy()
    state = None
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            if msg.get("protocol") != "agent-fun/replay/v2":
                raise SystemExit("unknown protocol %r" % (msg.get("protocol"),))
            state = Replay(msg)
        elif kind == "batch":
            state.apply_batch(msg)
            orders = strategy.on_batch(state, msg)
            if len(orders) > state.hello["caps"]["max_orders_per_batch"]:
                orders = orders[:state.hello["caps"]["max_orders_per_batch"]]
            reply = {"type": "reply", "seq": msg["seq"], "orders": orders}
            state.note_orders(orders)
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break
        else:
            raise SystemExit("unknown message type %r" % (kind,))
    return 0


if __name__ == "__main__":
    sys.exit(main())
