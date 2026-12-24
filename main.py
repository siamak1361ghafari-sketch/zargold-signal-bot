import os, re, json, time, sqlite3, threading, logging
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
import websocket
import pandas as pd
from flask import Flask, jsonify

# ZARGOLD - Hiva live price + Twelve Data candles
# Manual signals only. This program never places trades.
app = Flask(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

HIVA_WS = 'wss://hivaex.ir/ounce/ws/ounce/live-bars/'
HIVA_SUB = '0~hivaex~ounce~gold'
TOKEN = os.getenv('TELEGRAM_BOT_TOKEN', '')
CHAT_ID = os.getenv('TELEGRAM_CHAT_ID', '')
TWELVE_KEY = os.getenv('TWELVE_DATA_API_KEY', '')
DB = 'zargold.db'
MAX_AGE = 15
RISK = 4.0
PRICE = None
PRICE_AT = 0.0
PRICE_LOCK = threading.Lock()
LAST_SIGNAL_AT = 0.0
LAST_SIGNAL_CANDLE = None


def db():
    return sqlite3.connect(DB, timeout=20)


def init_db():
    with db() as c:
        c.execute('''CREATE TABLE IF NOT EXISTS signals(
            id INTEGER PRIMARY KEY AUTOINCREMENT, side TEXT, entry REAL,
            sl REAL, tp1 REAL, tp2 REAL, tp3 REAL, status TEXT,
            result TEXT DEFAULT '', created TEXT)''')


def telegram(text):
    if not TOKEN or not CHAT_ID:
        logging.warning('Telegram environment variables are missing')
        return False
    try:
        r = requests.post(f'https://api.telegram.org/bot{TOKEN}/sendMessage',
                          json={'chat_id': CHAT_ID, 'text': text}, timeout=15)
        r.raise_for_status()
        return bool(r.json().get('ok'))
    except Exception as e:
        logging.error('Telegram send: %s', e)
        return False


def parse_hiva(obj):
    if isinstance(obj, bytes):
        obj = obj.decode('utf-8', 'ignore')
    if isinstance(obj, str):
        try:
            return parse_hiva(json.loads(obj))
        except Exception:
            m = re.search(r'["\']?(?:P|price|last)["\']?\s*[:=]\s*["\']?([0-9]+(?:\.[0-9]+)?)', obj, re.I)
            return float(m.group(1)) if m else None
    if isinstance(obj, list):
        for item in obj:
            p = parse_hiva(item)
            if p:
                return p
    if isinstance(obj, dict):
        sym = str(obj.get('TSYM', obj.get('symbol', 'gold'))).lower()
        if sym and not any(x in sym for x in ('gold', 'ounce')):
            return None
        for k in ('P', 'price', 'last', 'p'):
            try:
                p = float(obj[k])
                if p > 0:
                    return p
            except (KeyError, TypeError, ValueError):
                pass
        for k in ('data', 'result'):
            if k in obj:
                p = parse_hiva(obj[k])
                if p:
                    return p
    return None


def on_hiva_message(ws, message):
    global PRICE, PRICE_AT
    p = parse_hiva(message)
    if p:
        with PRICE_LOCK:
            PRICE, PRICE_AT = p, time.time()
        logging.info('HIVA PRICE: %.2f', p)


def hiva_loop():
    while True:
        try:
            ws = websocket.WebSocketApp(
                HIVA_WS,
                on_open=lambda w: w.send(HIVA_SUB),
                on_message=on_hiva_message,
                on_error=lambda w, e: logging.error('Hiva websocket: %s', e),
                on_close=lambda w, code, msg: logging.warning('Hiva disconnected'))
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            logging.error('Hiva loop: %s', e)
        time.sleep(5)


def live_price():
    with PRICE_LOCK:
        p, stamp = PRICE, PRICE_AT
    if p is None:
        return None, 'هنوز قیمت از هیوا دریافت نشده است.'
    age = time.time() - stamp
    if age > MAX_AGE:
        return None, f'قیمت هیوا قدیمی است ({age:.0f} ثانیه).'
    return p, None


def get_candles():
    if not TWELVE_KEY:
        raise RuntimeError('TWELVE_DATA_API_KEY تنظیم نشده است.')
    r = requests.get('https://api.twelvedata.com/time_series', params={
        'symbol': 'XAU/USD', 'interval': '5min', 'outputsize': 500,
        'timezone': 'UTC', 'apikey': TWELVE_KEY}, timeout=25)
    r.raise_for_status()
    payload = r.json()
    if 'values' not in payload:
        raise RuntimeError(payload.get('message', str(payload)))
    df = pd.DataFrame(payload['values'])
    df['datetime'] = pd.to_datetime(df['datetime'], utc=True)
    for k in ('open', 'high', 'low', 'close'):
        df[k] = pd.to_numeric(df[k], errors='coerce')
    return df.dropna().sort_values('datetime').set_index('datetime')


def resample_closed(df, rule):
    out = df.resample(rule, label='left', closed='left').agg({
        'open': 'first', 'high': 'max', 'low': 'min', 'close': 'last'}).dropna()
    now = pd.Timestamp.now(tz='UTC')
    return out[out.index + pd.Timedelta(rule) <= now]


def indicators(df):
    if len(df) < 60:
        raise RuntimeError('کندل بسته‌شده کافی نیست.')
    x = df.copy()
    c, h, l = x.close, x.high, x.low
    x['ema20'] = c.ewm(span=20, adjust=False).mean()
    x['ema50'] = c.ewm(span=50, adjust=False).mean()
    d = c.diff()
    gain, loss = d.clip(lower=0), -d.clip(upper=0)
    ag = gain.ewm(alpha=1/14, adjust=False).mean()
    al = loss.ewm(alpha=1/14, adjust=False).mean()
    x['rsi'] = 100 - 100 / (1 + ag / al.replace(0, 1e-9))
    prev = c.shift(1)
    tr = pd.concat([h-l, (h-prev).abs(), (l-prev).abs()], axis=1).max(axis=1)
    x['atr'] = tr.ewm(alpha=1/14, adjust=False).mean()
    up, down = h.diff(), -l.diff()
    plus = up.where((up > down) & (up > 0), 0)
    minus = down.where((down > up) & (down > 0), 0)
    atr = x.atr.replace(0, 1e-9)
    pdi = 100 * plus.ewm(alpha=1/14, adjust=False).mean() / atr
    mdi = 100 * minus.ewm(alpha=1/14, adjust=False).mean() / atr
    dx = 100 * (pdi-mdi).abs() / (pdi+mdi).replace(0, 1e-9)
    x['pdi'], x['mdi'] = pdi, mdi
    x['adx'] = dx.ewm(alpha=1/14, adjust=False).mean()
    return x.dropna()


def blocked_hours():
    n = datetime.now(ZoneInfo('America/New_York'))
    return (n.weekday() == 4 and n.hour >= 17) or (n.weekday() in (0,1,2,3) and n.hour == 17)


def analyze():
    global LAST_SIGNAL_AT, LAST_SIGNAL_CANDLE
    price, err = live_price()
    if err:
        return {'decision': 'NO ENTRY', 'reason': err}
    if blocked_hours():
        return {'decision': 'NO ENTRY', 'reason': 'محدودیت ساعت بازار'}
    raw = get_candles()
    frames = {
        '5m': indicators(raw),
        '15m': indicators(resample_closed(raw, '15min')),
        '1h': indicators(resample_closed(raw, '1h')),
        '4h': indicators(resample_closed(raw, '4h'))}
    required = {'5m': 100, '15m': 60, '1h': 60, '4h': 30}
    for name, count in required.items():
        if len(frames[name]) < count:
            return {'decision': 'NO ENTRY', 'reason': f'کندل کامل {name} کافی نیست.'}
    rows = {k: v.iloc[-1] for k, v in frames.items()}
    trends = {k: ('BUY' if r.ema20 > r.ema50 else 'SELL' if r.ema20 < r.ema50 else 'NONE') for k,r in rows.items()}
    if len(set(trends.values())) != 1 or 'NONE' in trends.values():
        return {'decision': 'NO ENTRY', 'reason': 'روند تایم‌فریم‌ها هم‌جهت نیست.'}
    side, r = trends['5m'], rows['5m']
    candle = frames['5m'].iloc[-1]
    candle_range = float(candle.high - candle.low)
    if candle_range <= 0:
        return {'decision': 'NO ENTRY', 'reason': 'کندل نامعتبر'}
    close_pos = float(candle.close-candle.low) / candle_range
    if float(r.adx) < 18:
        return {'decision': 'NO ENTRY', 'reason': 'ADX کمتر از 18'}
    if side == 'BUY':
        if not 54 <= r.rsi <= 68 or r.pdi <= r.mdi or close_pos < .65:
            return {'decision': 'NO ENTRY', 'reason': 'فیلترهای خرید تأیید نشد.'}
        sl, t1, t2, t3 = price-4, price+4, price+6, price+8
    else:
        if not 32 <= r.rsi <= 46 or r.mdi <= r.pdi or close_pos > .35:
            return {'decision': 'NO ENTRY', 'reason': 'فیلترهای فروش تأیید نشد.'}
        sl, t1, t2, t3 = price+4, price-4, price-6, price-8
    if abs(price-float(candle.close)) > float(r.atr)*.75:
        return {'decision': 'NO ENTRY', 'reason': 'فاصله قیمت از کندل زیاد است.'}
    if time.time()-LAST_SIGNAL_AT < 900:
        return {'decision': 'NO ENTRY', 'reason': 'حداقل ۱۵ دقیقه فاصله بین سیگنال‌ها رعایت نشده.'}
    candle_id = str(frames['5m'].index[-1])
    if candle_id == LAST_SIGNAL_CANDLE:
        return {'decision': 'NO ENTRY', 'reason': 'برای این کندل قبلاً بررسی سیگنال انجام شده.'}
    with db() as con:
        opened = con.execute("SELECT COUNT(*) FROM signals WHERE status='ENTERED'").fetchone()[0]
        if opened:
            return {'decision': 'NO ENTRY', 'reason': 'یک معامله ثبت‌شده هنوز باز است.'}
        cur = con.execute('''INSERT INTO signals(side,entry,sl,tp1,tp2,tp3,status,created)
            VALUES(?,?,?,?,?,?,?,?)''', (side,price,sl,t1,t2,t3,'WAITING',datetime.utcnow().isoformat()))
        sid = cur.lastrowid
    LAST_SIGNAL_AT, LAST_SIGNAL_CANDLE = time.time(), candle_id
    return {'decision': side, 'id': sid, 'entry': round(price,2), 'sl': round(sl,2),
            'tp1': round(t1,2), 'tp2': round(t2,2), 'tp3': round(t3,2),
            'rsi': round(float(r.rsi),1), 'adx': round(float(r.adx),1), 'trends': trends}


def analyze_and_notify():
    try:
        result = analyze()
        if result['decision'] in ('BUY','SELL'):
            msg = (f"ZARGOLD #{result['id']}\n{result['decision']}\n"
                   f"Entry: {result['entry']}\nSL: {result['sl']}\n"
                   f"TP1: {result['tp1']}\nTP2: {result['tp2']}\nTP3: {result['tp3']}\n"
                   f"RSI: {result['rsi']} | ADX: {result['adx']}\n"
                   f"برای ثبت ورود دستی: /enter {result['id']}\nمعامله خودکار انجام نمی‌شود.")
            telegram(msg)
        return result
    except Exception as e:
        logging.exception('Analysis failed')
        return {'decision': 'ERROR', 'reason': str(e)}


def stats_text():
    with db() as con:
        wins = con.execute("SELECT COUNT(*) FROM signals WHERE result='WIN'").fetchone()[0]
        losses = con.execute("SELECT COUNT(*) FROM signals WHERE result='LOSS'").fetchone()[0]
        waiting = con.execute("SELECT COUNT(*) FROM signals WHERE status='WAITING'").fetchone()[0]
        entered = con.execute("SELECT COUNT(*) FROM signals WHERE status='ENTERED'").fetchone()[0]
    total = wins+losses
    rate = round(100*wins/total,1) if total else 0
    return f'برد: {wins}\nباخت: {losses}\nدر انتظار: {waiting}\nورود ثبت‌شده: {entered}\nدرصد برد: {rate}%'


def telegram_loop():
    offset = None
    while True:
        try:
            params = {'timeout': 20}
            if offset is not None: params['offset'] = offset
            data = requests.get(f'https://api.telegram.org/bot{TOKEN}/getUpdates', params=params, timeout=25).json()
            for u in data.get('result', []):
                offset = u['update_id']+1
                m = u.get('message', {})
                if str(m.get('chat',{}).get('id')) != CHAT_ID: continue
                cmd = m.get('text','').strip().split()
                if not cmd: continue
                name = cmd[0].lower()
                if name in ('/start','/help'):
                    telegram('ZARGOLD\n/status قیمت\n/check تحلیل\n/stats آمار\n/enter ID ثبت ورود دستی\n/win ID ثبت برد\n/loss ID ثبت باخت')
                elif name == '/status':
                    p,e = live_price(); telegram(f'HIVA: {p:.2f}' if not e else e)
                elif name == '/stats': telegram(stats_text())
                elif name == '/check':
                    x = analyze_and_notify()
                    if x['decision'] not in ('BUY','SELL'): telegram(f"{x['decision']}: {x.get('reason','')}")
                elif name in ('/enter','/win','/loss') and len(cmd)>1:
                    try:
                        sid = int(cmd[1])
                        with db() as con:
                            row = con.execute('SELECT status FROM signals WHERE id=?',(sid,)).fetchone()
                            if not row: telegram('شناسه پیدا نشد.'); continue
                            if name == '/enter' and row[0] == 'WAITING':
                                con.execute("UPDATE signals SET status='ENTERED' WHERE id=?",(sid,)); telegram(f'ورود دستی #{sid} ثبت شد.')
                            elif name in ('/win','/loss') and row[0] == 'ENTERED':
                                res = 'WIN' if name == '/win' else 'LOSS'
                                con.execute("UPDATE signals SET status='CLOSED',result=? WHERE id=?",(res,sid)); telegram(f'{res} برای #{sid} ثبت شد.')
                            else: telegram('وضعیت سیگنال برای این دستور مناسب نیست.')
                    except ValueError: telegram('مثال: /enter 12')
        except Exception as e:
            logging.error('Telegram polling: %s', e)
            time.sleep(5)


@app.get('/')
def home():
    p,e = live_price()
    return jsonify({'app':'ZARGOLD','status':'ok','hiva_price':p,'price_error':e,'manual_trading_only':True})

@app.get('/health')
def health():
    p,e = live_price()
    return jsonify({'ok':True,'hiva_connected':e is None,'price':p,'error':e})

@app.get('/price')
def price_endpoint():
    p,e = live_price()
    return jsonify({'price':p,'error':e})

@app.get('/check')
def check_endpoint():
    return jsonify(analyze_and_notify())


if __name__ == '__main__':
    init_db()
    threading.Thread(target=hiva_loop, daemon=True).start()
    if TOKEN and CHAT_ID:
        threading.Thread(target=telegram_loop, daemon=True).start()
    port = int(os.getenv('PORT','8080'))
    app.run(host='0.0.0.0', port=port)
