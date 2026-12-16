# Going live with real money

The bot places real orders only when `FIRST_ORBIT_LIVE=1`. Everything below can be
set up in advance while it keeps paper trading.

## One-time setup

1. **Static IP.** Zerodha rejects API orders from an IP that is not registered.
   Get a fixed outgoing IP for the bot and add it at developers.kite.trade
   (Profile, IP Whitelist). Zerodha links one IP to one account.
   - Railway: static outbound IPs need the Pro plan, are shared with other
     customers and come as a set of three. That may not fit Zerodha's rule.
   - Safer: a small VPS with its own IP. Either move the bot there, or keep
     Railway and set `KITE_PROXY=http://user:pass@vps-ip:port` so only Kite
     calls leave through the VPS.
2. **DDPI** active on the Zerodha account (needed to sell delivery shares by API).
3. **Railway variables**
   - `KITE_API_KEY`, `KITE_API_SECRET` (already set)
   - `DASH_PASSWORD` = a password for the dashboard (any username works)
   - Optional alerts on your phone: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`
   - Optional sizing: `BOT_CAPITAL`, `BOT_RISK_PER_TRADE`, `BOT_WEEKLY_RISK`
     (defaults 100000 / 800 / 3000)
4. Keep enough cash in the Zerodha account. The bot never spends more than the
   smaller of `BOT_CAPITAL` and the cash Zerodha reports.

## Switching on

1. Set `FIRST_ORBIT_LIVE=1` and redeploy.
2. On that boot the paper ledger is archived (table `trades_archive`) and the
   live ledger starts empty. Paper positions are never sold as real ones.
3. Press AUTHENTICATE on the dashboard. This is needed every trading morning
   before 9:15; the Kite session expires overnight.

Suggested first day: `BOT_CAPITAL=10000`, `BOT_RISK_PER_TRADE=100`,
`BOT_WEEKLY_RISK=300`, and watch one full buy and one full sell in Kite.

## What the bot does in live mode

- Buys and sells with limit orders placed slightly through the price, waits
  for the fill, and records the real fill price and quantity.
- Skips a buy if the price moved more than 1% since the signal.
- Places a stop and target at Zerodha (GTT) for every position. These work
  even if the bot or the server is down.
- Every cycle it compares its ledger with Zerodha: a stop that fired, shares
  sold by hand, a missing stop.
- New buys pause automatically when: no Kite login, IP not whitelisted,
  three order errors in a row, or the ledger and Zerodha disagree. Exits keep
  running. The dashboard shows a red banner with the reason.

## Switches

- `FIRST_ORBIT_HALT=1`: no new positions; existing ones are still managed.
- `FIRST_ORBIT_LIVE=0`: back to paper. Open real positions are handed back
  to you. The shares and their Zerodha stops stay as they are; manage them
  in Kite.

## Tests

`python3 test_live.py` runs the live logic against a simulated broker.
No real order has been sent by this code yet.
