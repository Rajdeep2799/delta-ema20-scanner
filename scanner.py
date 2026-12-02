import os
import json
import time
import requests
import pandas as pd
from datetime import datetime, timezone

BASE = "https://api.india.delta.exchange"
EMA_INTERVAL = 900
SUDDEN_INTERVAL = 300
PRICE_CHANGE_LIMIT = 3.0
VOLUME_MULTIPLIER = 3.0
OI_CHANGE_LIMIT = 0.3
BOOK_RATIO = 1.20
STATE_FILE = "scanner_state.json"

session = requests.Session()
session.headers.update({"User-Agent": "Delta-Combined-Scanner/1.0"})


def api_get(path, params=None):
    url = BASE + path
    for attempt in range(3):
        try:
            response = session.get(url, params=params, timeout=20)
            response.raise_for_status()
            data = response.json()
            if isinstance(data, dict) and data.get("success") is False:
                raise RuntimeError(str(data))
            return data
        except Exception as exc:
            if attempt == 2:
                print(f"API error {url}: {exc}")
                return None
            time.sleep(2)


def load_state():
    token = os.getenv("GITHUB_TOKEN")
    repo = os.getenv("GITHUB_REPOSITORY")
    if token and repo:
        url = f"https://api.github.com/repos/{repo}/contents/{STATE_FILE}"
        r = requests.get(url, headers={"Authorization": f"Bearer {token}",
                                       "Accept": "application/vnd.github+json"}, timeout=20)
        if r.status_code == 200:
            import base64
            obj = r.json()
            raw = base64.b64decode(obj["content"]).decode("utf-8")
            state = json.loads(raw)
            state["_sha"] = obj.get("sha")
            return state
    return {"ema_seen": [], "sudden_seen": [], "baseline_done": False,
            "last_ema_scan": 0, "_sha": None}


def save_state(state):
    token = os.getenv("GITHUB_TOKEN")
    repo = os.getenv("GITHUB_REPOSITORY")
    if not token or not repo:
        print("GITHUB_TOKEN/GITHUB_REPOSITORY missing; state not persisted.")
        return
    import base64
    clean = {k: v for k, v in state.items() if not k.startswith("_")}
    content = base64.b64encode(json.dumps(clean, indent=2).encode()).decode()
    url = f"https://api.github.com/repos/{repo}/contents/{STATE_FILE}"
    headers = {"Authorization": f"Bearer {token}",
               "Accept": "application/vnd.github+json"}
    payload = {"message": "Update scanner state", "content": content}
    if state.get("_sha"):
        payload["sha"] = state["_sha"]
    r = requests.put(url, headers=headers, json=payload, timeout=20)
    if r.status_code in (200, 201):
        state["_sha"] = r.json().get("content", {}).get("sha")
        print("State saved to GitHub.")
    else:
        print("State save failed:", r.status_code, r.text[:300])


def send_telegram(message):
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("Telegram secrets missing; alert skipped.")
        return
    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        r = requests.post(url, data={"chat_id": chat_id, "text": message},
                          timeout=20)
        print("Telegram:", r.status_code, r.text[:200])
    except Exception as exc:
        print("Telegram error:", exc)


def get_products():
    products, after = [], None
    while True:
        params = {" page_size": 100}
        params = {"page_size": 100}
        if after:
            params["after"] = after
        data = api_get("/v2/products", params)
        if not data or not isinstance(data, dict):
            break
        batch = data.get("result") or []
        products.extend(batch)
        after = (data.get("meta") or {}).get("after")
        if not after or not batch:
            break
    selected = []
    for p in products:
        if p.get("state") != "live":
            continue
        typ = p.get("product_type") or p.get("contract_type")
        if typ in ("spot", "perpetual_futures"):
            selected.append(p)
    print("Live spot/perpetual products:", len(selected))
    return selected


def candles(symbol, resolution, count=60):
    data = api_get("/v2/history/candles",
                   {"symbol": symbol, "resolution": resolution, "start": int(time.time()) - 60*60*24*40,
                    "end": int(time.time())})
    if not data or not isinstance(data, dict):
        return pd.DataFrame()
    rows = data.get("result") or []
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    needed = ["time", "open", "high", "low", "close", "volume"]
    if any(c not in df.columns for c in needed):
        return pd.DataFrame()
    for c in needed:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.dropna(subset=["time", "open", "high", "low", "close"])
    df = df.sort_values("time").drop_duplicates("time")
    seconds = {"5m": 300, "1h": 3600, "4h": 14400, "1d": 86400}.get(resolution, 300)
    now = int(time.time())
    df = df[df["time"] + seconds <= now]
    return df.tail(count).reset_index(drop=True)


def check_ema(product, state):
    symbol = product.get("symbol")
    if not symbol:
        return
    for tf in ("1h", "4h", "1d"):
        df = candles(symbol, tf, 60)
        if len(df) < 25:
            continue
        # Keep this calculation identical to the Google Colab scanner.
        df["ema20"] = df["close"].ewm(span=20, adjust=False).mean()
        a, b = df.iloc[-2], df.iloc[-1]
        direction = None
        if a["low"] <= a["ema20"] and a["close"] > a["ema20"] and \
           b["low"] <= b["ema20"] and b["close"] > b["ema20"]:
            direction = "BUY"
        elif a["high"] >= a["ema20"] and a["close"] < a["ema20"] and \
             b["high"] >= b["ema20"] and b["close"] < b["ema20"]:
            direction = "SELL"
        if direction:
            key = f"{symbol}_{tf}_{int(b['time'])}_{direction}"
            if key not in state["ema_seen"]:
                msg = (f"EMA20 {direction}\n{symbol} | {tf}\n"
                       f"Close: {b['close']}\nEMA20: {b['ema20']}")
                if state["baseline_done"]:
                    send_telegram(msg)
                state["ema_seen"].append(key)


def synthetic_values(symbol, count=3):
    df = candles(symbol, "5m", count)
    if len(df) < 2:
        return []
    return df["close"].tolist()


def orderbook_ratio(symbol):
    data = api_get(f"/v2/l2orderbook/{symbol}", {"depth": 5})
    if not data or not isinstance(data, dict):
        return None
    book = data.get("result") or data
    bids, asks = book.get("buy") or [], book.get("sell") or []
    try:
        bid_size = sum(float(x.get("size", 0)) for x in bids)
        ask_size = sum(float(x.get("size", 0)) for x in asks)
        if ask_size <= 0:
            return None
        return bid_size / ask_size
    except Exception:
        return None


def check_sudden(product, state):
    symbol = product.get("symbol")
    if not symbol:
        return
    df = candles(symbol, "5m", 30)
    if len(df) < 22:
        return
    last = df.iloc[-1]
    if not last["open"]:
        return
    avg_volume = df["volume"].iloc[-21:-1].mean()
    if not avg_volume or pd.isna(avg_volume):
        return
    change = (last["close"] - last["open"]) / last["open"] * 100
    volume_ratio = last["volume"] / avg_volume if avg_volume > 0 else 0
    if abs(change) < PRICE_CHANGE_LIMIT or volume_ratio < VOLUME_MULTIPLIER:
        return
    direction = "UP" if change > 0 else "DOWN"
    key = f"{symbol}_{int(last['time'])}_{direction}"
    if key in state["sudden_seen"]:
        return

    typ = product.get("product_type") or product.get("contract_type")
    oi_text, funding_text = "N/A", "N/A"
    signal = "WAIT"
    ratio = orderbook_ratio(symbol)
    book_text = "Unavailable" if ratio is None else f"{ratio:.2f}"
    if ratio is not None:
        if direction == "UP" and ratio >= BOOK_RATIO:
            signal = "BUY"
        elif direction == "DOWN" and ratio <= 1 / BOOK_RATIO:
            signal = "SELL"

    if typ == "perpetual_futures":
        oi = synthetic_values("OI:" + symbol, 3)
        funding = synthetic_values("FUNDING:" + symbol, 2)
        if len(oi) >= 2 and oi[-2] != 0:
            oi_change = (oi[-1] - oi[-2]) / abs(oi[-2]) * 100
            oi_text = f"{oi_change:.2f}%"
            if oi_change < -2:
                oi_text += " (possible liquidation pressure; not confirmed)"
            if oi_change < OI_CHANGE_LIMIT:
                signal = "WAIT"
        else:
            signal = "WAIT"
        if funding:
            funding_text = str(funding[-1])
    msg = (f"Sudden {direction} move\n{symbol} ({typ})\n"
           f"5m change: {change:.2f}% | Volume: {volume_ratio:.2f}x\n"
           f"Orderbook bid/ask: {book_text}\nOI change: {oi_text}\n"
           f"Funding: {funding_text}\nSignal: {signal}\n"
           "Alert only — no automatic trading.")
    if state["baseline_done"]:
        send_telegram(msg)
    state["sudden_seen"].append(key)


def main():
    state = load_state()
    products = get_products()
    if not products:
        print("No products returned. Check API response.")
        return

    now = int(time.time())
    baseline = not state.get("baseline_done", False)
    run_ema = baseline or now - int(state.get("last_ema_scan", 0)) >= EMA_INTERVAL

    for i, product in enumerate(products, 1):
        try:
            if run_ema:
                check_ema(product, state)
            check_sudden(product, state)
        except Exception as exc:
            print("Product scan error", product.get("symbol"), exc)
        if i % 20 == 0:
            print(f"Scanned {i}/{len(products)}")
        time.sleep(0.05)

    if run_ema:
        state["last_ema_scan"] = now
    if baseline:
        state["baseline_done"] = True
        send_telegram("Delta combined scanner baseline ready. New alerts will be sent from now on.")
    state["ema_seen"] = state["ema_seen"][-5000:]
    state["sudden_seen"] = state["sudden_seen"][-5000:]
    save_state(state)
    print("Scan completed:", datetime.now(timezone.utc).isoformat())


if __name__ == "__main__":
    main()
    
