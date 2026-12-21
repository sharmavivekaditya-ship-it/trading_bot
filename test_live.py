"""
Tests for the live execution layer against a simulated Zerodha.
Run:  python3 test_live.py        (no network, no real orders)
"""
import os, sys, sqlite3, tempfile, types, time, json, base64, urllib.request, urllib.error

MODE = sys.argv[1] if len(sys.argv) > 1 else "all"


class TokenException(Exception):
    pass


class FakeKite:
    """Minimal Zerodha simulator."""
    def __init__(self):
        self.token = None
        self.cash = 100000.0
        self.hold = {}            # sym -> qty (settled)
        self.day = {}             # sym -> net CNC qty today
        self.book = {}            # order_id -> dict
        self.gtts = {}            # id -> dict
        self.n = 1000
        self.fill_mode = "full"   # full | none | partial | reject | ip | token
        self.fill_price = None    # override avg fill price
        self.calls = []

    def set_access_token(self, t): self.token = t
    def instruments(self, ex): return [{"tradingsymbol": s, "tick_size": 0.05} for s in ("AAA", "BBB", "CCC")]
    def margins(self, seg): return {"available": {"live_balance": self.cash}}
    def holdings(self): return [{"tradingsymbol": s, "quantity": q, "t1_quantity": 0} for s, q in self.hold.items()]
    def positions(self): return {"net": [{"tradingsymbol": s, "product": "CNC", "exchange": "NSE", "quantity": q}
                                         for s, q in self.day.items()]}
    def orders(self): return list(self.book.values())

    def place_order(self, **kw):
        self.calls.append(("place_order", kw))
        if self.fill_mode == "token": raise TokenException("Incorrect `api_key` or `access_token`.")
        if self.fill_mode == "ip": raise Exception("Order placement not allowed from this IP address")
        self.n += 1; oid = str(self.n)
        q, px, side = kw["quantity"], kw["price"], kw["transaction_type"]
        o = {"order_id": oid, "tradingsymbol": kw["tradingsymbol"], "transaction_type": side,
             "tag": kw.get("tag"), "quantity": q, "price": px, "status": "OPEN",
             "filled_quantity": 0, "average_price": 0, "status_message": None}
        if self.fill_mode == "reject":
            o.update(status="REJECTED", status_message="Insufficient funds")
        elif self.fill_mode in ("full", "partial"):
            f = q if self.fill_mode == "full" else max(1, q // 2)
            avg = self.fill_price if self.fill_price is not None else px
            o.update(filled_quantity=f, average_price=avg, status="COMPLETE" if f == q else "OPEN")
            sgn = 1 if side == "BUY" else -1
            self.day[kw["tradingsymbol"]] = self.day.get(kw["tradingsymbol"], 0) + sgn * f
            self.cash -= sgn * f * avg
        self.book[oid] = o
        return oid

    def order_history(self, oid): return [dict(self.book[oid])]
    def cancel_order(self, variety, order_id):
        self.calls.append(("cancel", order_id))
        if self.book[order_id]["status"] not in ("COMPLETE", "REJECTED"):
            self.book[order_id]["status"] = "CANCELLED"

    def place_gtt(self, **kw):
        self.calls.append(("place_gtt", kw))
        self.n += 1
        self.gtts[self.n] = {"id": self.n, "status": "active", "type": kw["trigger_type"],
                             "condition": {"trigger_values": kw["trigger_values"]},
                             "orders": [dict(o, result=None) for o in kw["orders"]]}
        return {"trigger_id": self.n}
    def get_gtt(self, gid): return json.loads(json.dumps(self.gtts[gid]))
    def delete_gtt(self, gid):
        self.calls.append(("delete_gtt", gid)); self.gtts[gid]["status"] = "deleted"

    # --- simulate the exchange side ---
    def fire_gtt(self, gid, leg, avg, complete=True, with_order_id=True):
        g = self.gtts[gid]; o = g["orders"][leg]
        self.n += 1; oid = str(self.n)
        sym, q = o["tradingsymbol"], o["quantity"]
        self.book[oid] = {"order_id": oid, "tradingsymbol": sym, "transaction_type": "SELL", "tag": None,
                          "quantity": q, "price": o["price"], "status": "COMPLETE" if complete else "OPEN",
                          "filled_quantity": q if complete else 0, "average_price": avg if complete else 0,
                          "status_message": None}
        if complete:
            self.day[sym] = self.day.get(sym, 0) - q
        g["status"] = "triggered"
        o["result"] = {"triggered_at": g["condition"]["trigger_values"][leg],
                       "order_result": {"status": "success", "order_id": oid if with_order_id else ""}}
        return oid


def fresh(live):
    d = tempfile.mkdtemp()
    con = sqlite3.connect(os.path.join(d, "t.db"))
    con.executescript("""
    CREATE TABLE trades (id TEXT PRIMARY KEY, sym TEXT, direction TEXT, entry REAL, sl REAL, target REAL,
      qty INTEGER, risk_amt REAL, target_gain REAL, rr REAL, score REAL DEFAULT 0, status TEXT DEFAULT 'open',
      pnl REAL DEFAULT 0, days_held INTEGER DEFAULT 0, opened_at TEXT, closed_at TEXT, exit_reason TEXT);
    CREATE TABLE weekly_stats (week_start TEXT PRIMARY KEY, pnl REAL DEFAULT 0, risk_used REAL DEFAULT 0,
      wins INTEGER DEFAULT 0, losses INTEGER DEFAULT 0, time_exits INTEGER DEFAULT 0);
    CREATE UNIQUE INDEX idx_one_open_per_sym ON trades(sym) WHERE status='open';
    """)
    live.init_tables(con)
    k = FakeKite()
    tok = {"v": "tok"}
    alerts = []
    lb = live.LiveBroker("key", lambda: tok["v"], lambda: tok.update(v=None),
                         kite_factory=lambda key: k, sleep=lambda s: None, alert=alerts.append)
    return con, k, lb, tok, alerts


booked = []
def book(con, tid, price, pnl, reason):
    booked.append((tid, price, pnl, reason))
    con.execute("UPDATE trades SET status=?,pnl=?,exit_reason=? WHERE id=?",
                ("win" if pnl > 0 else "loss", pnl, reason, tid)); con.commit()

def trade(con, sym):
    r = con.execute("SELECT id,sym,entry,qty,sl,target,status,pnl,exit_reason FROM trades WHERE sym=? "
                    "ORDER BY opened_at DESC", (sym,)).fetchone()
    return dict(zip("id sym entry qty sl target status pnl exit_reason".split(), r)) if r else None

PASS = []
def check(name, cond, detail=""):
    if not cond:
        print(f"FAIL  {name}  {detail}"); sys.exit(1)
    PASS.append(name); print(f"ok    {name}")


def unit():
    import live
    # round_tick
    check("tick rounding", live.round_tick(100.07, 0.05) == 100.05 and live.round_tick(100.07, 0.05, up=True) == 100.10
          and live.round_tick(100.10, 0.05) == 100.10 and live.round_tick(2713.4, 0.1, up=True) == 2713.4)

    # B. buy fills at a different price; ledger = real fill; OCO GTT placed
    con, k, lb, tok, al = fresh(live)
    k.fill_price = 100.20
    r = lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    t = trade(con, "AAA")
    check("buy: real fill recorded", r["ok"] and t["entry"] == 100.20 and t["qty"] == 50, str(r))
    po = [c for c in k.calls if c[0] == "place_order"][0][1]
    check("buy: marketable LIMIT, CNC, tick-rounded", po["order_type"] == "LIMIT" and po["product"] == "CNC"
          and po["price"] == 100.30 and "market" not in str(po).lower(), str(po))
    g = list(k.gtts.values())[0]
    check("buy: stop+target placed at Zerodha", g["type"] == "two-leg" and g["condition"]["trigger_values"] == [97.0, 106.0]
          and g["orders"][0]["quantity"] == 50 and g["orders"][0]["price"] == 95.05 and g["orders"][1]["price"] == 105.45, str(g))
    check("buy: risk uses real fill", abs(r["risk"] - 50 * (100.20 - 97.0)) < 0.01)

    # cash cap
    con, k, lb, tok, al = fresh(live); k.cash = 2500
    r = lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("buy: sized down to real cash", r["ok"] and r["qty"] == 24, str(r))
    con, k, lb, tok, al = fresh(live); k.cash = 50
    r = lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("buy: refused with no cash", not r["ok"] and trade(con, "AAA") is None and not k.book)

    # C. not filled -> cancelled, nothing in ledger
    con, k, lb, tok, al = fresh(live); k.fill_mode = "none"
    r = lb.open_position(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    st = con.execute("SELECT state FROM live_trades").fetchone()[0]
    check("buy: unfilled order cancelled, no position", not r["ok"] and trade(con, "AAA") is None
          and st == "FAILED" and any(c[0] == "cancel" for c in k.calls) and not k.gtts)

    # D. partial buy
    con, k, lb, tok, al = fresh(live); k.fill_mode = "partial"
    r = lb.open_position(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("buy: partial fill booked at filled qty", r["ok"] and r["qty"] == 5 and trade(con, "AAA")["qty"] == 5
          and list(k.gtts.values())[0]["orders"][0]["quantity"] == 5, str(r))

    # reject
    con, k, lb, tok, al = fresh(live); k.fill_mode = "reject"
    for _ in range(3): lb.open_position(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("buy: 3 rejections pause buying", not lb.can_buy()[0] and trade(con, "AAA") is None)

    # unknown tick -> refuse
    con, k, lb, tok, al = fresh(live)
    r = lb.open_position(con, "ZZZ", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("buy: unknown symbol refused", not r["ok"] and not k.book)

    # E. bot exit: GTT removed first, sell at real fill
    con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)   # fills 100.30
    gid = list(k.gtts)[0]; k.fill_price = 103.10
    r = lb.close_position(con, trade(con, "AAA"), 103.5, "STALL")
    check("sell: GTT deleted before selling", k.gtts[gid]["status"] == "deleted")
    check("sell: P&L from real fills", r["closed"] and r["price"] == 103.10 and abs(r["pnl"] - 50 * (103.10 - 100.30)) < 0.01, str(r))
    check("sell: nothing left at broker", k.day["AAA"] == 0)

    # F. GTT fired while bot idle
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    gid = list(k.gtts)[0]; k.fire_gtt(gid, 0, 96.90)
    lb.reconcile(con, book)
    check("reconcile: broker stop booked at its fill", len(booked) == 1 and booked[0][1] == 96.90
          and booked[0][3] == "HARD_STOP(GTT)" and abs(booked[0][2] - 50 * (96.90 - 100.30)) < 0.01, str(booked))
    n = len(k.book); lb.reconcile(con, book)
    check("reconcile: no double action", len(booked) == 1 and len(k.book) == n)

    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.fire_gtt(list(k.gtts)[0], 1, 106.0)
    lb.reconcile(con, book)
    check("reconcile: broker target booked", booked and booked[0][3] == "TARGET_HIT(GTT)")

    # triggered, order id not exposed, same day -> found in order book
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.fire_gtt(list(k.gtts)[0], 0, 96.80, with_order_id=False)
    lb.reconcile(con, book)
    check("reconcile: GTT fill found via order book", booked and booked[0][1] == 96.80)

    # triggered on an earlier day (order book empty) -> booked at trigger, marked approximate
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.fire_gtt(list(k.gtts)[0], 0, 96.80, with_order_id=False); k.book.clear(); k.day.clear()
    lb.reconcile(con, book)
    check("reconcile: old GTT fill booked at trigger, flagged ~", booked and booked[0][1] == 97.0 and "~" in booked[0][3], str(booked))

    # G. gap through the stop: GTT order pending -> bot cancels it and sells
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    oid = k.fire_gtt(list(k.gtts)[0], 0, 0, complete=False)
    lb.reconcile(con, book)
    check("gap: pending GTT order left for the sell path", not booked)
    k.fill_price = 93.0
    r = lb.close_position(con, trade(con, "AAA"), 93.2, "HARD_STOP")
    check("gap: pending order cancelled, sold once", r["closed"] and k.book[oid]["status"] == "CANCELLED"
          and k.day["AAA"] == 0 and r["price"] == 93.0, str(r))

    # H. sold by hand in Kite, same day
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    gid = list(k.gtts)[0]; k.fill_price = 101.0
    k.place_order(tradingsymbol="AAA", transaction_type="SELL", quantity=50, price=101.0)
    lb.reconcile(con, book)
    check("manual sell in Kite: booked at that fill, GTT removed", booked and booked[0][3] == "EXTERNAL_SELL"
          and booked[0][1] == 101.0 and k.gtts[gid]["status"] == "deleted", str(booked))

    # shares gone, no trace -> human needed, buys paused, close clears it
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.day.clear(); k.book.clear()
    lb.reconcile(con, book)
    check("mismatch: flagged, buys paused, not auto-booked", "AAA" in lb.mismatch and not lb.can_buy()[0] and not booked and al)
    r = lb.open_position(con, "BBB", 5, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("mismatch: buy refused", not r["ok"] and trade(con, "BBB") is None)
    r = lb.close_position(con, trade(con, "AAA"), 99.0, "MANUAL_CLOSE")
    check("mismatch: dashboard close clears it without selling", r["closed"] and "EXTERNAL" in r["reason"]
          and not lb.mismatch and not [c for c in k.calls if c[0] == "place_order" and c[1]["transaction_type"] == "SELL"])

    # holdings unreadable -> do nothing destructive
    booked.clear(); con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.holdings = lambda: (_ for _ in ()).throw(Exception("gateway timeout"))
    lb.reconcile(con, book)
    r = lb.close_position(con, trade(con, "AAA"), 99.0, "STALL")
    check("broker unreadable: no booking, no blind sell", not booked and not r["closed"] and not lb.mismatch)

    # GTT cancelled by Zerodha -> re-placed
    con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.gtts[list(k.gtts)[0]]["status"] = "cancelled"
    lb.reconcile(con, book)
    check("GTT lost: re-placed", len(k.gtts) == 2 and list(k.gtts.values())[1]["status"] == "active")

    # I. no token
    con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    tok["v"] = None
    r = lb.close_position(con, trade(con, "AAA"), 104, "STALL")
    check("no login: no buy, no sell, position kept, alert sent", not lb.can_buy()[0] and not r["closed"]
          and trade(con, "AAA")["status"] == "open" and any("login" in a.lower() for a in al))
    check("no login: broker stop still active", list(k.gtts.values())[0]["status"] == "active")

    # token dies mid-session
    con, k, lb, tok, al = fresh(live); k.fill_mode = "token"
    r = lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("expired session: token cleared, login requested", not r["ok"] and tok["v"] is None and not lb.ready())

    # J. IP not whitelisted
    con, k, lb, tok, al = fresh(live); k.fill_mode = "ip"
    r = lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("IP not whitelisted: buying blocked with clear reason", not r["ok"] and "IP" in lb.can_buy()[1] and al, lb.can_buy()[1])

    # K. crash between order and ledger write
    con, k, lb, tok, al = fresh(live)
    old = "2020-01-01T00:00:00"
    con.execute("INSERT INTO live_trades (trade_id,sym,tag,state,qty,sl,target,rr,score,realised,created_at,updated_at) "
                "VALUES ('AAA_1','AAA','FOx','PENDING_BUY',10,97,106,2,7,0,?,?)", (old, old)); con.commit()
    k.place_order(tradingsymbol="AAA", transaction_type="BUY", quantity=10, price=100.3, tag="FOx")
    lb.reconcile(con, book)
    t = trade(con, "AAA")
    check("crash recovery: untracked buy adopted and protected", t and t["qty"] == 10 and t["entry"] == 100.3 and len(k.gtts) == 1)

    # M. sell does not fill
    con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.fill_mode = "none"
    r = lb.close_position(con, trade(con, "AAA"), 103, "STALL")
    sells = [c for c in k.calls if c[0] == "place_order" and c[1]["transaction_type"] == "SELL"]
    check("sell unfilled: 2 attempts, still open, stop re-placed", not r["closed"] and len(sells) == 2
          and sells[1][1]["price"] < sells[0][1]["price"] and trade(con, "AAA")["status"] == "open"
          and list(k.gtts.values())[-1]["status"] == "active" and k.day["AAA"] == 50)

    # N. partial sell
    con, k, lb, tok, al = fresh(live)
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    k.fill_mode = "partial"; k.fill_price = 103.0
    r = lb.close_position(con, trade(con, "AAA"), 103, "STALL")
    t = trade(con, "AAA"); left = k.day["AAA"]
    check("partial sell: remainder open, protected for the right qty", not r["closed"] and t["qty"] == left and left > 0
          and list(k.gtts.values())[-1]["orders"][0]["quantity"] == left, f"{t} {left}")
    k.fill_mode = "full"
    r = lb.close_position(con, trade(con, "AAA"), 103, "STALL")
    check("partial sell: final P&L counts every share", r["closed"] and abs(r["pnl"] - 50 * (103.0 - 100.30)) < 0.01 and k.day["AAA"] == 0, str(r))

    # user holds the same stock personally: bot sells only its own qty
    con, k, lb, tok, al = fresh(live); k.hold["AAA"] = 200
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    lb.close_position(con, trade(con, "AAA"), 103, "STALL")
    check("own holdings untouched", k.hold["AAA"] + k.day["AAA"] == 200)

    # halt switch
    con, k, lb, tok, al = fresh(live); os.environ["FIRST_ORBIT_HALT"] = "1"
    r = lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    os.environ.pop("FIRST_ORBIT_HALT")
    check("halt switch blocks buys", not r["ok"] and not k.book)

    # L. mode switch
    con, k, lb, tok, al = fresh(live)
    con.execute("INSERT INTO trades (id,sym,entry,qty,sl,target,status,opened_at) VALUES ('P1','AAA',100,5,97,106,'open','x')"); con.commit()
    check("switch: paper stays paper", live.handle_mode_switch(con, False) == "" and trade(con, "AAA"))
    m = live.handle_mode_switch(con, True)
    check("switch paper->live: paper ledger archived, live starts empty", "archived 1" in m and trade(con, "AAA") is None
          and con.execute("SELECT COUNT(*) FROM trades_archive").fetchone()[0] == 1)
    check("switch: idempotent", live.handle_mode_switch(con, True) == "")
    lb.open_position(con, "AAA", 50, 100.0, 97.0, 106.0, 2.0, 7.0)
    m = live.handle_mode_switch(con, False, lambda s: 102.0)
    check("switch live->paper: real position handed back, stop kept", trade(con, "AAA")["exit_reason"] == "LIVE_HANDOVER"
          and list(k.gtts.values())[0]["status"] == "active" and k.day["AAA"] == 50)


def integration(live_mode):
    """Import the real bot.py and drive its own functions."""
    d = tempfile.mkdtemp(); os.chdir(d)
    os.environ["FIRST_ORBIT_LIVE"] = "1" if live_mode else "0"
    os.environ["KITE_API_KEY"] = "key"; os.environ["PORT"] = "18181" if live_mode else "18182"
    os.environ["DASH_PASSWORD"] = "s3cret" if live_mode else ""
    import bot, live, pandas as pd
    k = FakeKite()
    px = {"AAA": 100.0}
    class T:
        def __init__(self, s): self.s = s.replace(".NS", "")
        def history(self, **kw):
            return pd.DataFrame({"Close": [px.get(self.s, 100.0)] * 30})
    bot.yf.Ticker = T
    bot.is_market_open = lambda: True
    con = bot.init_db()
    live.handle_mode_switch(con, live_mode)
    if live_mode:
        bot.broker.lb.kite_factory = lambda key: k
        bot.broker.lb.sleep = lambda s: None
        check("bot live: starts with no token (no crash loop)", bot.broker.live and not bot.broker.lb.ready())
        ok, q, e, r = bot.open_trade(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
        check("bot live: no login -> no buy", not ok and not k.book)
        bot._save_token("tok")
        check("bot live: token saved/read (IST expiry)", bot._get_saved_token() == "tok" and bot.broker.lb.ready())
    k.fill_price = 100.2
    ok, q, e, r = bot.open_trade(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    if live_mode:
        check("bot live: open_trade books real fill + GTT", ok and e == 100.2 and len(k.gtts) == 1)
    else:
        check("bot paper: open_trade simulated at signal price, no broker", ok and e == 100.0 and q == 10 and not k.book)
        check("bot paper: live module untouched", bot.broker.lb is None)
    # stale signal: price has gapped away from the signal price -> no buy
    px["BBB"] = 95.9
    ok2, *_ = bot.open_trade(con, "BBB", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    check("stale signal (gap) is skipped", not ok2 and not con.execute("SELECT 1 FROM trades WHERE sym='BBB'").fetchone())
    px["BBB"] = 100.4
    ok2, q2, e2, r2 = bot.open_trade(con, "BBB", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    if not live_mode:
        check("paper fills at the fresh price", ok2 and e2 == 100.4 and abs(r2 - 10 * 3.4) < 0.01)
    con.execute("DELETE FROM trades WHERE sym='BBB'"); con.commit()
    if live_mode: k.day.pop("BBB", None); k.fill_price = 100.2
    # target hit through the bot's own loop
    px["AAA"] = 106.5; k.fill_price = 106.3
    bot.manage_positions(con)
    row = con.execute("SELECT status,pnl,exit_reason,entry FROM trades WHERE sym='AAA'").fetchone()
    if live_mode:
        check("bot live: manage_positions sells for real, books fill", row[0] == "win" and row[2] == "TARGET_HIT"
              and abs(row[1] - 10 * (106.3 - 100.2)) < 0.01 and k.day["AAA"] == 0, str(row))
    else:
        check("bot paper: manage_positions books at price (unchanged)", row[0] == "win" and row[2] == "TARGET_HIT"
              and abs(row[1] - 10 * 6.5) < 0.01 and not k.book, str(row))
    ws = con.execute("SELECT pnl,wins,losses,risk_used FROM weekly_stats").fetchone()
    check("weekly stats updated once", ws[1] == 1 and ws[2] == 0 and abs(ws[0] - row[1]) < 0.01, str(ws))
    # stop
    px["AAA"] = 100.0; k.fill_price = 100.0
    con.execute("DELETE FROM trades"); con.commit()
    bot.open_trade(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
    px["AAA"] = 96.5; k.fill_price = 96.4
    bot.manage_positions(con)
    row = con.execute("SELECT status,pnl,exit_reason FROM trades WHERE sym='AAA'").fetchone()
    check("stop exit books a loss + weekly risk", row[0] == "loss" and row[2] == "HARD_STOP"
          and con.execute("SELECT risk_used FROM weekly_stats").fetchone()[0] > 0, str(row))

    # dashboard
    bot.start_dashboard(); time.sleep(1.5)
    base = f"http://127.0.0.1:{os.environ['PORT']}"
    def get(path, pw=None, method="GET"):
        req = urllib.request.Request(base + path, method=method, data=b"" if method == "POST" else None)
        if pw: req.add_header("Authorization", "Basic " + base64.b64encode(f"v:{pw}".encode()).decode())
        try:
            with urllib.request.urlopen(req, timeout=20) as r: return r.status, r.read().decode()
        except urllib.error.HTTPError as e: return e.code, e.read().decode()
    check("dashboard: health open", get("/health")[0] == 200)
    if live_mode:
        px["AAA"] = 100.0; k.fill_price = 100.0
        con.execute("DELETE FROM trades"); con.commit()
        bot.open_trade(con, "AAA", 10, 100.0, 97.0, 106.0, 2.0, 7.0)
        check("dashboard: page needs password", get("/")[0] == 401 and get("/", "wrong")[0] == 401 and get("/", "s3cret")[0] == 200)
        check("dashboard: close needs password", get("/api/close/AAA", method="POST")[0] == 401 and k.day["AAA"] == 10)
        k.fill_price = 101.0
        c, body = get("/api/close/AAA", "s3cret", "POST")
        check("dashboard: close sells for real at fill", c == 200 and json.loads(body)["price"] == 101.0 and k.day["AAA"] == 0, body)
        c, body = get("/api/status", "s3cret")
        st = json.loads(body)
        check("dashboard: status shows LIVE + broker state", st.get("mode") == "LIVE" and st["live"]["authed"] is True, body[:300])
        os.environ["DASH_PASSWORD"] = ""
        check("dashboard live without password: close refused", get("/api/close/AAA", method="POST")[0] == 403)
    else:
        check("dashboard paper: open as before", get("/")[0] == 200)
        st = json.loads(get("/api/status")[1])
        check("dashboard paper: status PAPER, no live block", st.get("mode") == "PAPER" and st.get("live") is None)


if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    sys.modules["kiteconnect"] = types.ModuleType("kiteconnect")
    if MODE in ("all", "unit"): unit()
    if MODE == "paper": integration(False)
    if MODE == "live": integration(True)
    print(f"\n{len(PASS)} checks passed ({MODE})")
