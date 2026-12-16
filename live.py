"""
First-Orbit Trader PRO - live execution layer (Zerodha Kite Connect).

Only used when FIRST_ORBIT_LIVE=1. Paper mode never touches this module.

What it does
  * Buys and sells with marketable LIMIT orders (API market orders need a
    market-protection field; a limit a little through the price fills the same
    way and can never fill far away from what the bot saw).
  * Waits for the order to finish and records the REAL fill price and quantity.
  * Places a stop + target at Zerodha for every position (GTT, one-cancels-other)
    so the position is protected even if the bot or the server is down.
  * Reconciles every cycle: GTT fired, shares sold by hand, GTT missing.
  * Writes an "intent" row before every buy so a crash between the order and
    the ledger write cannot leave an untracked position.
"""
import os, time, math, json, sqlite3, logging, threading, urllib.request, urllib.parse
from datetime import datetime, date, timedelta

log = logging.getLogger("bot")

BUY_BUFFER        = 0.003   # buy limit  = signal price + 0.3%  (don't chase past this)
SELL_BUFFER       = 0.005   # sell limit = last price  - 0.5%
SELL_BUFFER_RETRY = 0.015   # second attempt if the first did not fill
GTT_STOP_BUFFER   = 0.02    # GTT stop leg: limit 2% under the trigger
GTT_TGT_BUFFER    = 0.005   # GTT target leg: limit 0.5% under the trigger
FILL_WAIT         = 20      # seconds to wait for a fill before cancelling
MAX_ORDER_ERRORS  = 3       # consecutive order errors before buying is blocked

DONE = ("COMPLETE", "REJECTED", "CANCELLED")


def _now():
    return datetime.now().isoformat()


def round_tick(price, tick, up=False):
    """Round a price to the instrument's tick size (down by default)."""
    tick = tick if tick and tick > 0 else 0.05
    n = price / tick
    n = math.ceil(n - 1e-9) if up else math.floor(n + 1e-9)
    return round(n * tick, 2)


def init_tables(con):
    con.executescript("""
    CREATE TABLE IF NOT EXISTS live_trades (
        trade_id      TEXT PRIMARY KEY,
        sym           TEXT,
        tag           TEXT,
        state         TEXT,          -- PENDING_BUY | OPEN | CLOSED | FAILED
        qty           INTEGER,
        sl            REAL,
        target        REAL,
        rr            REAL,
        score         REAL,
        buy_order_id  TEXT,
        buy_avg       REAL,
        gtt_id        TEXT,
        gtt_kind      TEXT,          -- oco | stop
        realised      REAL DEFAULT 0, -- P&L already booked by partial sells
        sell_order_id TEXT,
        sell_avg      REAL,
        note          TEXT,
        created_at    TEXT,
        updated_at    TEXT
    );
    CREATE TABLE IF NOT EXISTS bot_meta (key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()


def notify(text):
    """Optional Telegram alert. Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID."""
    tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not (tok and chat):
        return False
    try:
        data = urllib.parse.urlencode(
            {"chat_id": chat, "text": "First-Orbit: " + text}).encode()
        urllib.request.urlopen(
            f"https://api.telegram.org/bot{tok}/sendMessage", data=data, timeout=6)
        return True
    except Exception as e:
        log.warning(f"  notify failed: {e}")
        return False


class LiveBroker:
    """All real-money actions go through here."""

    def __init__(self, api_key, token_getter, token_clear=None, kite_factory=None,
                 sleep=time.sleep, alert=notify):
        self.api_key      = api_key
        self.token_getter = token_getter
        self.token_clear  = token_clear
        self.sleep        = sleep
        self.alert        = alert
        self.lock         = threading.RLock()
        self.kite         = None
        self._token       = None
        self._ticks       = {}
        self._ticks_day   = None
        self.order_errors = 0
        self.block_reason = ""       # set when buying must stop (IP not whitelisted etc.)
        self.mismatch     = {}       # sym -> text, needs a human
        self.unprotected  = set()    # syms with no broker-side stop right now
        self._alerted     = set()
        if kite_factory is None:
            def kite_factory(key):
                from kiteconnect import KiteConnect
                proxy = os.environ.get("KITE_PROXY", "").strip()
                kw = {"proxies": {"http": proxy, "https": proxy}} if proxy else {}
                return KiteConnect(api_key=key, **kw)
        self.kite_factory = kite_factory

    # ── session ──────────────────────────────────────────────────────────────
    def ready(self):
        """True when there is a usable Kite session for today."""
        token = self.token_getter()
        if not token:
            self.kite, self._token = None, None
            return False
        if self.kite is None or token != self._token:
            try:
                self.kite = self.kite_factory(self.api_key)
                self.kite.set_access_token(token)
                self._token = token
            except Exception as e:
                log.error(f"  LIVE: Kite init failed: {e}")
                self.kite, self._token = None, None
                return False
        return True

    def _fail(self, e, what):
        """Classify an API error. Returns a short code."""
        name, msg = type(e).__name__, str(e)
        if name == "TokenException":
            log.error(f"  LIVE: Kite session expired during {what} - login needed")
            if self.token_clear:
                try: self.token_clear()
                except Exception: pass
            self.kite, self._token = None, None
            return "NO_TOKEN"
        if "ip" in msg.lower().split() or "static ip" in msg.lower() or "ip address" in msg.lower():
            self.block_reason = "Zerodha rejected the order: server IP is not whitelisted"
            self._alert_once("ip", self.block_reason)
            return "IP_BLOCKED"
        log.error(f"  LIVE: {what} failed: {name}: {msg}")
        return "ERROR"

    def _alert_once(self, key, text):
        if key == "login":
            # only nag about the morning login on trading days, 08:30-15:30 IST
            t = datetime.utcnow() + timedelta(hours=5, minutes=30)
            if t.weekday() >= 5 or not (8 * 60 + 30 <= t.hour * 60 + t.minute <= 15 * 60 + 30):
                return
        k = (key, date.today().isoformat())
        if k not in self._alerted:
            self._alerted.add(k)
            log.error(f"  LIVE ALERT: {text}")
            try: self.alert(text)
            except Exception: pass

    # ── instruments / ticks ──────────────────────────────────────────────────
    def tick(self, sym):
        today = date.today().isoformat()
        if self._ticks_day != today or not self._ticks:
            try:
                rows = self.kite.instruments("NSE")
                self._ticks = {r["tradingsymbol"]: float(r.get("tick_size") or 0)
                               for r in rows if r.get("tradingsymbol")}
                self._ticks_day = today
            except Exception as e:
                log.warning(f"  LIVE: instrument list unavailable ({e})")
                self._ticks = {}
        t = self._ticks.get(sym)
        return t if t and t > 0 else None

    # ── holdings / cash ──────────────────────────────────────────────────────
    def held_map(self):
        """Shares actually in the account per symbol (settled + T1 + today's net).
        Returns None if the broker could not be read."""
        try:
            held = {}
            for h in self.kite.holdings() or []:
                s = h.get("tradingsymbol")
                held[s] = held.get(s, 0) + int(h.get("quantity") or 0) + int(h.get("t1_quantity") or 0)
            for p in (self.kite.positions() or {}).get("net", []):
                if p.get("product") == "CNC" and p.get("exchange", "NSE") == "NSE":
                    s = p.get("tradingsymbol")
                    held[s] = held.get(s, 0) + int(p.get("quantity") or 0)
            return held
        except Exception as e:
            self._fail(e, "holdings read")
            return None

    def available_cash(self):
        try:
            m = self.kite.margins("equity") or {}
            av = m.get("available", {})
            v = av.get("live_balance", av.get("cash"))
            return float(v) if v is not None else None
        except Exception as e:
            self._fail(e, "margin read")
            return None

    def can_buy(self):
        """(ok, reason). Buying is refused whenever anything looks wrong."""
        if os.environ.get("FIRST_ORBIT_HALT", "0") == "1":
            return False, "halted (FIRST_ORBIT_HALT=1)"
        if not self.ready():
            self._alert_once("login", "Kite login needed - no buying until you press Authenticate")
            return False, "Kite login needed"
        if self.block_reason:
            return False, self.block_reason
        if self.order_errors >= MAX_ORDER_ERRORS:
            return False, f"{self.order_errors} order errors in a row - restart to clear"
        if self.mismatch:
            return False, "ledger does not match Zerodha: " + ", ".join(sorted(self.mismatch))
        return True, ""

    # ── raw order helpers ────────────────────────────────────────────────────
    def _await(self, order_id, wait=FILL_WAIT):
        """Wait for an order to finish; cancel what is left after `wait` seconds."""
        last, t0 = {}, 0
        while True:
            try:
                hist = self.kite.order_history(order_id)
                last = hist[-1] if hist else {}
            except Exception as e:
                self._fail(e, "order status")
            if last.get("status") in DONE:
                break
            if t0 >= wait:
                try:
                    self.kite.cancel_order(variety="regular", order_id=order_id)
                except Exception as e:
                    log.warning(f"  LIVE: cancel {order_id} failed: {e}")
                self.sleep(1)
                try:
                    hist = self.kite.order_history(order_id)
                    last = hist[-1] if hist else last
                except Exception:
                    pass
                break
            self.sleep(1); t0 += 1
        return {
            "order_id": order_id,
            "status":   last.get("status", "UNKNOWN"),
            "filled":   int(last.get("filled_quantity") or 0),
            "avg":      float(last.get("average_price") or 0),
            "msg":      last.get("status_message") or "",
        }

    def _order(self, side, sym, qty, price, tag):
        try:
            oid = self.kite.place_order(
                variety="regular", exchange="NSE", tradingsymbol=sym,
                transaction_type=side, quantity=int(qty), product="CNC",
                order_type="LIMIT", price=price, validity="DAY", tag=tag)
        except Exception as e:
            code = self._fail(e, f"{side} {sym}")
            self.order_errors += 1
            return {"status": code, "filled": 0, "avg": 0.0, "msg": str(e), "order_id": None}
        res = self._await(str(oid))
        if res["status"] == "REJECTED" and res["filled"] == 0:
            self.order_errors += 1
            log.error(f"  LIVE: {side} {sym} rejected: {res['msg']}")
        else:
            self.order_errors = 0
        return res

    def _find_orders(self, sym=None, side=None, tag=None):
        try:
            out = []
            for o in self.kite.orders() or []:
                if sym and o.get("tradingsymbol") != sym: continue
                if side and o.get("transaction_type") != side: continue
                if tag and o.get("tag") != tag: continue
                out.append(o)
            return out
        except Exception as e:
            self._fail(e, "order book read")
            return None

    # ── ledger helpers ───────────────────────────────────────────────────────
    @staticmethod
    def _lt(con, trade_id):
        cur = con.execute("SELECT * FROM live_trades WHERE trade_id=?", (trade_id,))
        row = cur.fetchone()
        if not row:
            return None
        return dict(zip([c[0] for c in cur.description], row))

    @staticmethod
    def _set(con, trade_id, **kw):
        kw["updated_at"] = _now()
        sets = ",".join(f"{k}=?" for k in kw)
        con.execute(f"UPDATE live_trades SET {sets} WHERE trade_id=?", (*kw.values(), trade_id))
        con.commit()

    @staticmethod
    def _insert_trade(con, trade_id, sym, entry, sl, target, qty, rr, score):
        risk = round(qty * max(entry - sl, 0), 2)
        con.execute("""
            INSERT INTO trades
            (id,sym,direction,entry,sl,target,qty,risk_amt,target_gain,rr,score,
             status,pnl,days_held,opened_at,exit_reason)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,'open',0,0,?,?)
        """, (trade_id, sym, "BUY", entry, sl, target, qty, risk,
              round(qty * abs(target - entry), 2), rr, score, _now(), ""))
        con.commit()
        return risk

    # ── BUY ──────────────────────────────────────────────────────────────────
    def open_position(self, con, sym, qty, ref, sl, target, rr, score):
        """Buy `qty` of `sym`. Returns {ok, qty, price, risk, note}."""
        with self.lock:
            ok, why = self.can_buy()
            if not ok:
                return {"ok": False, "note": why}
            tick = self.tick(sym)
            if not tick:
                return {"ok": False, "note": "no tick size for symbol - buy refused"}
            if con.execute("SELECT 1 FROM trades WHERE sym=? AND status='open'", (sym,)).fetchone():
                return {"ok": False, "note": "already open"}
            limit = round_tick(ref * (1 + BUY_BUFFER), tick, up=True)
            cash = self.available_cash()
            if cash is None:
                return {"ok": False, "note": "could not read available cash"}
            if qty * limit > cash:
                qty = int(cash / limit)
            if qty < 1:
                return {"ok": False, "note": f"not enough cash at Zerodha (Rs.{cash:.0f})"}
            stamp = time.time_ns() // 1000            # microseconds: never collides
            trade_id = f"{sym}_{stamp}"
            tag = ("FO" + format(stamp, "x"))[:20]
            con.execute(
                "INSERT INTO live_trades (trade_id,sym,tag,state,qty,sl,target,rr,score,"
                "realised,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,0,?,?)",
                (trade_id, sym, tag, "PENDING_BUY", qty, sl, target, rr, score, _now(), _now()))
            con.commit()
            res = self._order("BUY", sym, qty, limit, tag)
            if res["filled"] <= 0:
                self._set(con, trade_id, state="FAILED", buy_order_id=res["order_id"],
                          note=f"{res['status']}: {res['msg']}"[:200])
                return {"ok": False, "note": f"not filled ({res['status']}) {res['msg']}"}
            fq, fp = res["filled"], res["avg"] or limit
            try:
                risk = self._insert_trade(con, trade_id, sym, fp, sl, target, fq, rr, score)
            except Exception as e:
                self._set(con, trade_id, buy_order_id=res["order_id"], buy_avg=fp, qty=fq,
                          note=f"LEDGER WRITE FAILED: {e}"[:200])
                self.mismatch[sym] = "bought but ledger write failed"
                self._alert_once("ledger" + sym, f"BOUGHT {fq} {sym} but could not write the ledger: {e}")
                return {"ok": False, "note": "ledger write failed after fill"}
            self._set(con, trade_id, state="OPEN", buy_order_id=res["order_id"], buy_avg=fp, qty=fq)
            log.info(f"  LIVE BUY {sym} filled {fq}/{qty} @ Rs.{fp:.2f} (limit {limit})")
            try: self.alert(f"BOUGHT {fq} {sym} @ {fp:.2f}  SL {sl}  TGT {target}")
            except Exception: pass
            self.protect(con, trade_id, last_price=fp)
            return {"ok": True, "qty": fq, "price": fp, "risk": risk, "note": ""}

    # ── GTT protection ───────────────────────────────────────────────────────
    def protect(self, con, trade_id, last_price=None):
        """Place the stop + target at Zerodha for an open live trade."""
        lt = self._lt(con, trade_id)
        if not lt or lt["state"] != "OPEN" or lt["gtt_id"]:
            return bool(lt and lt["gtt_id"])
        sym, qty, sl, tgt = lt["sym"], int(lt["qty"]), float(lt["sl"]), float(lt["target"] or 0)
        tick = self.tick(sym) or 0.05
        last = float(last_price or lt["buy_avg"] or 0)
        sl_trig = round_tick(sl, tick)
        if last <= sl_trig:
            # already at/through the stop: the bot's own loop will exit it now
            self.unprotected.add(sym)
            return False
        stop_leg = {"exchange": "NSE", "tradingsymbol": sym, "transaction_type": "SELL",
                    "quantity": qty, "order_type": "LIMIT", "product": "CNC",
                    "price": round_tick(sl_trig * (1 - GTT_STOP_BUFFER), tick)}
        gid, kind = None, None
        tgt_trig = round_tick(tgt, tick, up=True) if tgt else 0
        if tgt_trig and last < tgt_trig:
            tgt_leg = dict(stop_leg, price=round_tick(tgt_trig * (1 - GTT_TGT_BUFFER), tick))
            try:
                r = self.kite.place_gtt(trigger_type="two-leg", tradingsymbol=sym, exchange="NSE",
                                        trigger_values=[sl_trig, tgt_trig], last_price=last,
                                        orders=[stop_leg, tgt_leg])
                gid, kind = str(r.get("trigger_id")), "oco"
            except Exception as e:
                if self._fail(e, f"GTT stop+target {sym}") == "NO_TOKEN":
                    self.unprotected.add(sym); return False
        if not gid:
            try:
                r = self.kite.place_gtt(trigger_type="single", tradingsymbol=sym, exchange="NSE",
                                        trigger_values=[sl_trig], last_price=last, orders=[stop_leg])
                gid, kind = str(r.get("trigger_id")), "stop"
            except Exception as e:
                self._fail(e, f"GTT stop {sym}")
        if not gid or gid == "None":
            self.unprotected.add(sym)
            self._alert_once("noprot" + sym, f"{sym}: could NOT place the stop at Zerodha - "
                             "the bot is watching it, but there is no broker-side stop")
            return False
        self.unprotected.discard(sym)
        self._set(con, trade_id, gtt_id=gid, gtt_kind=kind)
        log.info(f"  LIVE GTT {sym} [{kind}] id {gid}  stop {sl_trig}" +
                 (f"  target {tgt_trig}" if kind == "oco" else ""))
        return True

    def _gtt_state(self, gtt_id):
        """-> (status, order_id_or_None, raw). status None if unreadable."""
        try:
            g = self.kite.get_gtt(int(gtt_id)) or {}
        except Exception as e:
            self._fail(e, "GTT read")
            return None, None, {}
        oid = None
        for o in g.get("orders") or []:
            r = o.get("result") or {}
            x = (r.get("order_result") or {}).get("order_id")
            if x:
                oid = str(x)
            if r and (r.get("order_result") or {}).get("status") != "failed":
                # no order id exposed: remember the leg's limit as a rough fill
                g["_approx_px"] = float(r.get("triggered_at") or o.get("price") or 0)
        return g.get("status"), oid, g

    def _drop_gtt(self, con, lt):
        """Remove the broker stop before the bot sells. True if it is safe to sell."""
        if not lt.get("gtt_id"):
            return True
        st, oid, _ = self._gtt_state(lt["gtt_id"])
        if st is None:
            return False
        if st == "active":
            try:
                self.kite.delete_gtt(int(lt["gtt_id"]))
            except Exception as e:
                self._fail(e, "GTT delete")
                return False
        elif st == "triggered" and oid:
            # the GTT already sent a sell: cancel whatever of it is still pending
            try:
                last = (self.kite.order_history(oid) or [{}])[-1]
                if last.get("status") not in DONE:
                    self.kite.cancel_order(variety="regular", order_id=oid)
                    self.sleep(1)
            except Exception as e:
                self._fail(e, "GTT order cancel")
                return False
        self._set(con, lt["trade_id"], gtt_id=None, gtt_kind=None)
        return True

    # ── SELL ─────────────────────────────────────────────────────────────────
    def close_position(self, con, trade, ref, reason):
        """Sell an open live trade.
        Returns {closed, price, qty, pnl, reason, note}. closed=False means the
        position is still (partly) open and the caller must not book it."""
        with self.lock:
            tid, sym = trade["id"], trade["sym"]
            entry, qty = float(trade["entry"]), int(trade["qty"] or 0)
            if not self.ready():
                self._alert_once("login", "Kite login needed - cannot sell until you press Authenticate")
                return {"closed": False, "note": "Kite login needed"}
            lt = self._lt(con, tid)
            if not lt:
                return {"closed": False, "note": "not a live trade"}
            if not self._drop_gtt(con, lt):
                return {"closed": False, "note": "could not clear the Zerodha stop - will retry"}
            realised = float(lt.get("realised") or 0)
            held = self.held_map()
            if held is None:
                return {"closed": False, "note": "could not read holdings - will retry"}
            have = max(0, int(held.get(sym, 0)))
            if have <= 0:
                # nothing left to sell: it went out through the GTT or was sold by hand
                px, src = self._last_sell_price(sym), "EXTERNAL"
                if px is None:
                    px, src = ref, "EXTERNAL_UNPRICED"
                pnl = round(realised + (px - entry) * qty, 2)
                self._set(con, tid, state="CLOSED", sell_avg=px, note=src)
                self.mismatch.pop(sym, None); self.unprotected.discard(sym)
                return {"closed": True, "price": px, "qty": qty, "pnl": pnl,
                        "reason": f"{reason}({src})", "note": ""}
            sell_qty = min(qty, have)
            tick = self.tick(sym) or (1.0 if ref >= 100 else 0.05)
            sold, value, last_oid = 0, 0.0, None
            for buf in (SELL_BUFFER, SELL_BUFFER_RETRY):
                left = sell_qty - sold
                if left <= 0:
                    break
                limit = round_tick(ref * (1 - buf), tick)
                res = self._order("SELL", sym, left, limit, (lt.get("tag") or "FO")[:18] + "S")
                last_oid = res["order_id"] or last_oid
                if res["filled"] > 0:
                    sold += res["filled"]; value += res["filled"] * (res["avg"] or limit)
                if res["status"] in ("NO_TOKEN", "IP_BLOCKED"):
                    break
            if sold <= 0:
                self.unprotected.add(sym)
                self._alert_once("sellfail" + sym, f"SELL {sym} did not fill - still holding, will retry")
                self.protect(con, tid, last_price=ref)
                return {"closed": False, "note": "sell not filled"}
            avg = value / sold
            part = round((avg - entry) * sold, 2)
            remaining = qty - sold
            if remaining > 0 and have - sold > 0:
                # partial: keep the rest open and protected
                self._set(con, tid, qty=remaining, realised=realised + part, sell_order_id=last_oid)
                con.execute("UPDATE trades SET qty=? WHERE id=?", (remaining, tid)); con.commit()
                self.protect(con, tid, last_price=ref)
                log.warning(f"  LIVE SELL {sym} partial {sold}/{qty} @ Rs.{avg:.2f} - {remaining} still open")
                return {"closed": False, "note": f"partial fill {sold}/{qty}"}
            pnl = round(realised + part, 2)
            self._set(con, tid, state="CLOSED", sell_order_id=last_oid, sell_avg=avg, qty=sold)
            self.unprotected.discard(sym); self.mismatch.pop(sym, None)
            log.info(f"  LIVE SELL {sym} filled {sold} @ Rs.{avg:.2f}")
            try: self.alert(f"SOLD {sold} {sym} @ {avg:.2f}  [{reason}]  P&L {pnl:+.0f}")
            except Exception: pass
            return {"closed": True, "price": round(avg, 2), "qty": sold, "pnl": pnl,
                    "reason": reason, "note": ""}

    def _last_sell_price(self, sym):
        orders = self._find_orders(sym=sym, side="SELL")
        best = None
        for o in orders or []:
            if o.get("status") == "COMPLETE" and float(o.get("average_price") or 0) > 0:
                best = float(o["average_price"])
        return best

    # ── RECONCILE (every cycle) ──────────────────────────────────────────────
    def reconcile(self, con, book_close):
        """Bring the ledger in line with Zerodha.
        book_close(con, trade_id, price, pnl, reason) writes the closed trade."""
        with self.lock:
            if not self.ready():
                return
            self._recover_pending(con)
            rows = con.execute(
                "SELECT t.id, t.sym, t.entry, t.qty, t.sl, t.target FROM trades t "
                "JOIN live_trades l ON l.trade_id=t.id WHERE t.status='open'").fetchall()
            if not rows:
                return
            held = self.held_map()
            for tid, sym, entry, qty, sl, target in rows:
                lt = self._lt(con, tid)
                entry, qty = float(entry), int(qty or 0)
                realised = float(lt.get("realised") or 0)
                if lt.get("gtt_id"):
                    st, oid, graw = self._gtt_state(lt["gtt_id"])
                    if st is None:
                        continue
                    if st == "triggered":
                        fin = None
                        if oid:
                            try: fin = (self.kite.order_history(oid) or [{}])[-1]
                            except Exception as e: self._fail(e, "GTT order read")
                        if fin and fin.get("status") == "COMPLETE":
                            px = float(fin.get("average_price") or 0) or float(sl)
                            hit = "TARGET_HIT" if target and px >= (float(sl) + float(target)) / 2 else "HARD_STOP"
                            pnl = round(realised + (px - entry) * qty, 2)
                            self._set(con, tid, state="CLOSED", sell_order_id=oid, sell_avg=px,
                                      gtt_id=None, note="GTT")
                            book_close(con, tid, px, pnl, f"{hit}(GTT)")
                            self.unprotected.discard(sym)
                            try: self.alert(f"{sym} closed by Zerodha GTT @ {px:.2f} [{hit}] P&L {pnl:+.0f}")
                            except Exception: pass
                            continue
                        if fin and fin.get("status") not in DONE:
                            continue      # GTT order still working; the sell path handles it
                        # triggered but no completed order we can see
                        if held is not None and held.get(sym, 0) <= 0:
                            px, approx = self._last_sell_price(sym), ""
                            if px is None and graw.get("_approx_px"):
                                # sold on a day the bot was not watching: the order book
                                # is gone, so book it at the trigger price and say so
                                px, approx = float(graw["_approx_px"]), "~"
                            if px is not None:
                                hit = "TARGET_HIT" if target and px >= (float(sl) + float(target)) / 2 else "HARD_STOP"
                                pnl = round(realised + (px - entry) * qty, 2)
                                self._set(con, tid, state="CLOSED", sell_avg=px, gtt_id=None, note="GTT" + approx)
                                book_close(con, tid, px, pnl, f"{hit}(GTT{approx})")
                                self.mismatch.pop(sym, None); self.unprotected.discard(sym)
                                continue
                            self._flag(sym, "stop fired at Zerodha but the fill was not found")
                            continue
                        self._set(con, tid, gtt_id=None, gtt_kind=None)   # failed GTT order: re-protect
                        lt["gtt_id"] = None
                    elif st != "active":
                        self._set(con, tid, gtt_id=None, gtt_kind=None)   # cancelled/expired: re-protect
                        lt["gtt_id"] = None
                if held is not None:
                    have = int(held.get(sym, 0))
                    if have <= 0:
                        px = self._last_sell_price(sym)
                        if px is not None:
                            if lt.get("gtt_id"):
                                try: self.kite.delete_gtt(int(lt["gtt_id"]))
                                except Exception: pass
                            pnl = round(realised + (px - entry) * qty, 2)
                            self._set(con, tid, state="CLOSED", sell_avg=px, gtt_id=None, note="EXTERNAL")
                            book_close(con, tid, px, pnl, "EXTERNAL_SELL")
                            self.mismatch.pop(sym, None)
                        else:
                            self._flag(sym, "ledger says open but Zerodha shows no shares")
                        continue
                    self.mismatch.pop(sym, None)
                    if have < qty:
                        log.warning(f"  LIVE: {sym} ledger qty {qty} > held {have} - using {have}")
                        con.execute("UPDATE trades SET qty=? WHERE id=?", (have, tid)); con.commit()
                        if lt.get("gtt_id"):
                            try: self.kite.delete_gtt(int(lt["gtt_id"]))
                            except Exception: pass
                        self._set(con, tid, qty=have, gtt_id=None, gtt_kind=None)
                        lt["gtt_id"] = None
                if not lt.get("gtt_id"):
                    self.protect(con, tid)

    def _flag(self, sym, text):
        self.mismatch[sym] = text
        self._alert_once("mm" + sym, f"{sym}: {text}. New buys are paused. "
                         "Check Kite, then close it from the dashboard to clear.")

    def _recover_pending(self, con):
        """A buy whose result was never written (crash mid-order)."""
        cutoff = (datetime.now() - timedelta(minutes=2)).isoformat()
        rows = con.execute(
            "SELECT trade_id, sym, tag, qty, sl, target, rr, score FROM live_trades "
            "WHERE state='PENDING_BUY' AND created_at < ?", (cutoff,)).fetchall()
        for tid, sym, tag, qty, sl, target, rr, score in rows:
            orders = self._find_orders(tag=tag)
            if orders is None:
                continue
            fq = sum(int(o.get("filled_quantity") or 0) for o in orders)
            if fq <= 0:
                if (datetime.now() - datetime.fromisoformat(
                        con.execute("SELECT created_at FROM live_trades WHERE trade_id=?",
                                    (tid,)).fetchone()[0])).days >= 1 or orders:
                    self._set(con, tid, state="FAILED", note="no fill found on recovery")
                continue
            val = sum(int(o.get("filled_quantity") or 0) * float(o.get("average_price") or 0) for o in orders)
            fp = val / fq
            try:
                if not con.execute("SELECT 1 FROM trades WHERE id=?", (tid,)).fetchone():
                    self._insert_trade(con, tid, sym, fp, sl, target, fq, rr, score)
                self._set(con, tid, state="OPEN", buy_avg=fp, qty=fq, note="recovered after restart")
                log.warning(f"  LIVE: recovered untracked buy {sym} {fq} @ Rs.{fp:.2f}")
                self._alert_once("rec" + tid, f"Recovered an untracked buy: {fq} {sym} @ {fp:.2f}")
            except Exception as e:
                self._flag(sym, f"untracked buy could not be recovered ({e})")

    # ── status for the dashboard ─────────────────────────────────────────────
    def status(self):
        ok, why = self.can_buy()
        return {
            "authed": self.kite is not None,
            "can_buy": ok,
            "blocked": why,
            "mismatch": dict(self.mismatch),
            "unprotected": sorted(self.unprotected),
        }


# ── PAPER <-> LIVE SWITCH ────────────────────────────────────────────────────
def handle_mode_switch(con, live, price_of=None):
    """Run once at boot. Keeps paper trades and real trades from ever mixing.

    paper -> live : the paper ledger is archived and cleared; live starts clean.
    live  -> paper: open real positions are handed back to you (their Zerodha
                    stops stay in place); the ledger marks them LIVE_HANDOVER.
    Returns a short description of what happened, or ''."""
    init_tables(con)
    row = con.execute("SELECT value FROM bot_meta WHERE key='ledger_mode'").fetchone()
    prev = row[0] if row else "PAPER"
    cur = "LIVE" if live else "PAPER"
    if prev == cur:
        if not row:
            con.execute("INSERT OR REPLACE INTO bot_meta VALUES ('ledger_mode', ?)", (cur,)); con.commit()
        return ""
    msg = ""
    if cur == "LIVE":
        n = con.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
        try:
            con.execute("CREATE TABLE IF NOT EXISTS trades_archive AS SELECT * FROM trades WHERE 0")
            con.execute("INSERT INTO trades_archive SELECT * FROM trades")
        except Exception as e:
            log.warning(f"  Switch: archive step failed ({e})")
        con.execute("DELETE FROM trades")
        con.execute("DELETE FROM weekly_stats")
        try: con.execute("DELETE FROM scan_log")
        except Exception: pass
        msg = f"PAPER -> LIVE: archived {n} paper trades, live ledger starts empty"
    else:
        rows = con.execute(
            "SELECT t.id, t.sym, t.entry, t.qty FROM trades t JOIN live_trades l "
            "ON l.trade_id=t.id WHERE t.status='open'").fetchall()
        for tid, sym, entry, qty in rows:
            px = None
            if price_of:
                try: px = price_of(sym)
                except Exception: px = None
            px = px or entry
            pnl = round((px - entry) * (qty or 0), 2)
            con.execute("UPDATE trades SET status=?,pnl=?,closed_at=?,exit_reason='LIVE_HANDOVER' WHERE id=?",
                        ("win" if pnl > 0 else "loss", pnl, _now(), tid))
            con.execute("UPDATE live_trades SET state='CLOSED', note='HANDOVER', updated_at=? WHERE trade_id=?",
                        (_now(), tid))
        msg = (f"LIVE -> PAPER: {len(rows)} real position(s) handed back to you. "
               "The shares and their Zerodha stops are untouched - manage them in Kite.")
    con.execute("INSERT OR REPLACE INTO bot_meta VALUES ('ledger_mode', ?)", (cur,))
    con.commit()
    log.warning("  " + msg)
    return msg
