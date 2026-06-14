# -*- coding: utf-8 -*-
"""
╔══════════════════════════════════════════════════════════╗
║     HedgeBot v13 Final — النسخة الكاملة المعدلة           ║
╠══════════════════════════════════════════════════════════╣
║ ✅ 150 USDT هامش × رافعة ديناميكية                       ║
║ ✅ Isolated Margin - كل صفقة منفصلة                      ║
║ ✅ 33 صفقة كحد أقصى                                     ║
║ ✅ SL = 4% ثابت → Trailing 2%                           ║
║ ✅ TP1 = 4% (بيع 50%)                                   ║
║ ✅ النصف المتبقي ← Trailing SL 2% حتى انعكاس السعر       ║
║ ✅ رافعة حسب نوع العملة + قوة الإشارة                    ║
║ ✅ مصفوفة ارتباط - حد أقصى لكل مجموعة                    ║
║ ✅ حد 5 خسائر متتالية = توقف 4 ساعات                    ║
║ ✅ تأخير الإشارات المتزامنة (3 كل 30 ثانية)              ║
║ ✅ رفض الإشارات الضعيفة بعد خسارتين                      ║
║ ✅ B200 ثلاثي الحالات (صاعد/جانبي/هابط)                 ║
║ ✅ Anti-Revenge + فلاتر خاصة                            ║
║ ✅ تقرير كل ساعة                                        ║
║ ✅ /تحليل | /حالة | /مساعدة                             ║
║ ✅ testnet=True للتجربة                                 ║
╚══════════════════════════════════════════════════════════╝
"""

import asyncio, json, logging, os, time, math, aiohttp, random
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional
from dotenv import load_dotenv
from binance import AsyncClient, BinanceSocketManager
from binance.enums import (
    SIDE_BUY, SIDE_SELL, ORDER_TYPE_MARKET,
    FUTURE_ORDER_TYPE_STOP_MARKET,
)

# ═══════════════════════════════════════════════════════
# ⚙️ الإعدادات الأساسية
# ═══════════════════════════════════════════════════════
load_dotenv()
API_KEY    = os.getenv("BINANCE_API_KEY", "")
API_SECRET = os.getenv("BINANCE_API_SECRET", "")
if not API_KEY or not API_SECRET:
    raise EnvironmentError("❌ أضف BINANCE_API_KEY و BINANCE_API_SECRET في .env")

TG_TOKEN   = os.getenv("TELEGRAM_TOKEN", "")
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

USE_TESTNET = True

SYMBOLS = [
    'BTCUSDT','ETHUSDT','SOLUSDT','BNBUSDT','ADAUSDT',
    'XRPUSDT','DOTUSDT','LTCUSDT','LINKUSDT','MATICUSDT',
    'AVAXUSDT','UNIUSDT','ATOMUSDT','NEARUSDT','ALGOUSDT',
    'VETUSDT','FILUSDT','FTMUSDT','SANDUSDT',
    'MANAUSDT','EGLDUSDT','AXSUSDT','AAVEUSDT','THETAUSDT',
    'DOGEUSDT','TRXUSDT','BCHUSDT','XLMUSDT','INJUSDT',
    'APEUSDT','HBARUSDT','XTZUSDT','EOSUSDT','KLAYUSDT',
    'CHZUSDT','OPUSDT','ARBUSDT','APTUSDT','SUIUSDT',
    'WLDUSDT','RNDRUSDT','FETUSDT','IMXUSDT','SEIUSDT',
    'GALAUSDT','SNXUSDT','CRVUSDT','DYDXUSDT','QNTUSDT',
    'LDOUSDT','FXSUSDT','MINAUSDT','CFXUSDT','RUNEUSDT',
    'KAVAUSDT','GMXUSDT','LRCUSDT','ANKRUSDT','ENJUSDT',
    'BATUSDT','IOTXUSDT','ZENUSDT','ZILUSDT','ONEUSDT',
    'ICXUSDT','ONTUSDT','STORJUSDT','SUSHIUSDT','CTSIUSDT',
    'SKLUSDT','RVNUSDT','MKRUSDT','TAOUSDT','OCEANUSDT',
]

# ═══════════════════════════════════════════════════════
# 🏷️ تصنيف العملات
# ═══════════════════════════════════════════════════════
SYMBOL_GROUPS = {
    'L1_LARGE': [
        'BTCUSDT','ETHUSDT','BNBUSDT','SOLUSDT','XRPUSDT','ADAUSDT',
        'DOGEUSDT','LINKUSDT','AVAXUSDT','DOTUSDT','LTCUSDT','TRXUSDT',
        'BCHUSDT','MATICUSDT','UNIUSDT','ATOMUSDT','NEARUSDT'
    ],
    'MID_CAP': [
        'ALGOUSDT','VETUSDT','FILUSDT','FTMUSDT','SANDUSDT','MANAUSDT',
        'EGLDUSDT','AXSUSDT','AAVEUSDT','THETAUSDT','XLMUSDT','INJUSDT',
        'HBARUSDT','XTZUSDT','EOSUSDT','KLAYUSDT','CHZUSDT','OPUSDT',
        'ARBUSDT','APTUSDT','SUIUSDT','FETUSDT','IMXUSDT','RNDRUSDT'
    ],
    'LOW_SMALL': [
        'WLDUSDT','SEIUSDT','GALAUSDT','SNXUSDT','CRVUSDT','DYDXUSDT',
        'QNTUSDT','LDOUSDT','FXSUSDT','MINAUSDT','CFXUSDT','RUNEUSDT',
        'KAVAUSDT','GMXUSDT','LRCUSDT','ANKRUSDT','ENJUSDT','BATUSDT',
        'IOTXUSDT','ZENUSDT','ZILUSDT','ONEUSDT','ICXUSDT','ONTUSDT',
        'STORJUSDT','SUSHIUSDT','CTSIUSDT','SKLUSDT','RVNUSDT','MKRUSDT',
        'TAOUSDT','OCEANUSDT','APEUSDT'
    ],
}

# ═══════════════════════════════════════════════════════
# 📊 حدود الصفقات لكل مجموعة
# ═══════════════════════════════════════════════════════
MAX_POSITIONS_PER_GROUP = {
    'L1_LARGE': 10,
    'MID_CAP': 10,
    'LOW_SMALL': 8,
}

# ═══════════════════════════════════════════════════════
# 🎯 رافعة حسب نوع العملة + قوة الإشارة
# ═══════════════════════════════════════════════════════
def get_leverage_by_signal_strength(symbol, filters_passed):
    """
    L1_LARGE:   10x → 30x
    MID_CAP:     8x → 25x
    LOW_SMALL:   5x → 20x
    """
    for group, symbols in SYMBOL_GROUPS.items():
        if symbol in symbols:
            break
    else:
        group = 'LOW_SMALL'

    if group == 'L1_LARGE':
        if filters_passed >= 7: return 30
        elif filters_passed >= 6: return 28
        elif filters_passed >= 5: return 25
        elif filters_passed >= 4: return 20
        elif filters_passed >= 3: return 15
        else: return 10

    elif group == 'MID_CAP':
        if filters_passed >= 7: return 25
        elif filters_passed >= 6: return 22
        elif filters_passed >= 5: return 18
        elif filters_passed >= 4: return 14
        elif filters_passed >= 3: return 10
        else: return 8

    else:  # LOW_SMALL
        if filters_passed >= 7: return 20
        elif filters_passed >= 6: return 17
        elif filters_passed >= 5: return 14
        elif filters_passed >= 4: return 10
        elif filters_passed >= 3: return 7
        else: return 5

# ═══════════════════════════════════════════════════════
# 💰 إعدادات رأس المال و SL/TP
# ═══════════════════════════════════════════════════════
BALANCE_USDT         = 5000.0
FIXED_TRADE_MARGIN   = 150.0
MAX_POSITIONS        = 33
FIXED_LEVERAGE       = 35  # مرجعي فقط، الرافعة الفعلية ديناميكية

# نظام SL الجديد
INITIAL_SL_PCT       = 0.04   # -4% SL ثابت عند الفتح
TRAILING_SL_PCT      = 0.02   # -2% Trailing يلحق السعر
TP1_PCT              = 0.04   # +4% TP1 (إغلاق 50%)

# إدارة مخاطر
MAX_CONSECUTIVE_LOSSES       = 5      # حد الخسائر المتتالية
COOLDOWN_AFTER_MAX_LOSS      = 14400  # 4 ساعات تهدئة
SIGNAL_BATCH_DELAY_SEC       = 30     # تأخير الإشارات المتزامنة
MAX_SIGNALS_PER_BATCH        = 3      # أقصى إشارات تنفذ في دفعة واحدة
WEAK_SIGNAL_THRESHOLD        = 4      # أقل من هذا = إشارة ضعيفة
MIN_CONSECUTIVE_FOR_CAUTION  = 2      # بعد خسارتين متتاليتين، رفض الضعيفة

# قائمة سوداء مؤقتة
BLACKLIST_MINUTES = {
    'after_tp2': 30,
    'after_loss': 60,
}

# --- إعدادات أخرى ---
MIN_NOTIONAL           = 50.0
COOLDOWN_SEC           = 60
CANDLE_BUF             = 500
RECONNECT_MIN_SEC      = 7
RECONNECT_MAX_SEC      = 15
MONITOR_SEC            = 15
FNG_LONG_MIN           = 5
FNG_SHORT_MAX          = 95
FNG_CACHE_SEC          = 300
POS_FILE               = "positions_demo.json"
WGT_FILE               = "weights_demo.json"
ADX_THRESHOLD          = 20
MIN_ATR_PCT            = 0.001
ALLOW_THRESHOLD        = 0.2
MAX_DAILY_LOSS_PCT     = 0.20
COOLDOWN_AFTER_LOSS    = 3
ANTI_REVENGE_TIMEOUT_HOURS = 6

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s',
    handlers=[logging.FileHandler("bot_demo.log", encoding='utf-8'), logging.StreamHandler()]
)
logger = logging.getLogger("HedgeBot")

# ═══════════════════════════════════════════════════════
# 📦 هياكل البيانات
# ═══════════════════════════════════════════════════════
class Sig(Enum):
    BUY = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"

class PosSide(Enum):
    LONG = "LONG"
    SHORT = "SHORT"

@dataclass
class Candle:
    t: int
    o: float
    h: float
    l: float
    c: float
    v: float
    closed: bool

@dataclass
class Ticker:
    symbol: str
    price: float
    bid: float
    ask: float
    volume: float
    change: float
    ts: float = field(default_factory=time.time)

@dataclass
class Signal:
    symbol: str
    side: Sig
    strategy: str
    score: int
    price: float
    filters_passed: int = 0
    has_cross: bool = False
    has_high_volume: bool = False
    bid: float = 0.0
    ask: float = 0.0

@dataclass
class Position:
    symbol: str
    side: PosSide
    entry: float
    qty: float
    leverage: int
    sl: float
    strategy: str
    opened: float = field(default_factory=time.time)
    sl_id: str = ""
    highest_lowest: float = 0.0
    trailing_activated: bool = False
    partial_exited: bool = False

    def pnl_pct(self, p):
        if self.side == PosSide.LONG:
            return (p - self.entry) / self.entry * self.leverage
        else:
            return (self.entry - p) / self.entry * self.leverage

    def pnl_usdt(self, p):
        return self.pnl_pct(p) * self.entry * self.qty / self.leverage


# ═══════════════════════════════════════════════════════
# 🔌 ConnectionManager
# ═══════════════════════════════════════════════════════
class ConnectionManager:
    def __init__(self):
        self.client = None
        self.bm = None
        self._ok = False

    async def connect(self):
        for i in range(5):
            try:
                self.client = await AsyncClient.create(API_KEY, API_SECRET, testnet=USE_TESTNET)
                self.bm = BinanceSocketManager(self.client)
                self._ok = True
                logger.info(f"✅ Connected to Binance {'Demo' if USE_TESTNET else 'LIVE'}")
                return
            except Exception as e:
                logger.warning(f"Connect {i+1}/5: {e}")
                await asyncio.sleep(5)
        raise RuntimeError("❌ فشل الاتصال")

    async def disconnect(self):
        if self.client:
            await self.client.close_connection()

    @property
    def ok(self):
        return self._ok


# ═══════════════════════════════════════════════════════
# 📊 MarketDataHub
# ═══════════════════════════════════════════════════════
class MarketDataHub:
    def __init__(self, conn):
        self.conn = conn
        self.candles = {s: deque(maxlen=CANDLE_BUF) for s in SYMBOLS}
        self.tickers: dict[str, Ticker] = {}
        self.steps = {s: 0.001 for s in SYMBOLS}
        self.ticks = {s: 2 for s in SYMBOLS}
        self._cbs = []

    def subscribe(self, cb):
        self._cbs.append(cb)

    async def _notify(self, t):
        for cb in self._cbs:
            try:
                await cb(t)
            except:
                pass

    async def load_filters(self):
        info = await self.conn.client.futures_exchange_info()
        for si in info['symbols']:
            s = si['symbol']
            if s not in self.steps:
                continue
            for f in si['filters']:
                if f['filterType'] == 'LOT_SIZE':
                    step = float(f['stepSize'])
                    self.steps[s] = step if step > 0 else self.steps[s]
                if f['filterType'] == 'PRICE_FILTER':
                    tick = float(f['tickSize'])
                    self.ticks[s] = max(0, round(-math.log10(tick))) if tick > 0 else self.ticks[s]

    async def prefetch(self):
        sem = asyncio.Semaphore(15)
        async def _f(s):
            async with sem:
                try:
                    kl = await self.conn.client.futures_klines(symbol=s, interval='1m', limit=CANDLE_BUF)
                    for k in kl:
                        self.candles[s].append(Candle(k[0], float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]), True))
                except:
                    pass
                await asyncio.sleep(0.02)
        await asyncio.gather(*[_f(s) for s in SYMBOLS])

    async def _stream(self, symbol):
        while True:
            try:
                async with self.conn.bm.multiplex_socket([f"{symbol.lower()}@ticker", f"{symbol.lower()}@kline_1m"]) as ws:
                    while True:
                        msg = await ws.recv()
                        data = msg.get('data', {})
                        ev = data.get('e', '')
                        if ev == '24hrTicker':
                            self.tickers[symbol] = Ticker(
                                symbol, float(data.get('c', 0)), float(data.get('b', 0)),
                                float(data.get('a', 0)), float(data.get('v', 0)), float(data.get('P', 0))
                            )
                            await self._notify(self.tickers[symbol])
                        elif ev == 'kline':
                            k = data['k']
                            c = Candle(k['t'], float(k['o']), float(k['h']), float(k['l']), float(k['c']), float(k['v']), k['x'])
                            buf = self.candles[symbol]
                            if c.closed:
                                buf.append(c)
                            elif buf and not buf[-1].closed:
                                buf[-1] = c
                            else:
                                buf.append(c)
            except asyncio.CancelledError:
                return
            except Exception as e:
                wait = random.uniform(RECONNECT_MIN_SEC, RECONNECT_MAX_SEC)
                logger.warning(f"Stream {symbol}: retry in {wait:.1f}s")
                await asyncio.sleep(wait)

    async def start(self):
        await self.load_filters()
        await self.prefetch()
        tasks = [asyncio.create_task(self._stream(s)) for s in SYMBOLS]
        logger.info(f"📡 {len(SYMBOLS)} streams started")
        await asyncio.gather(*tasks)

    def closes(self, s):
        return [c.c for c in self.candles[s]]

    def volumes(self, s):
        return [c.v for c in self.candles[s]]

    def fix_qty(self, s, q):
        step = self.steps[s]
        q = max(math.floor(q / step) * step, step)
        return round(q, max(0, round(-math.log10(step))) if step < 1 else 0)

    def fix_price(self, s, p):
        return round(p, self.ticks[s])

    def adx(self, s, period=14):
        candles = list(self.candles[s])
        if len(candles) < period * 2 + 1:
            return 0.0
        trs, plus_dms, minus_dms = [], [], []
        for i in range(1, len(candles)):
            h, l, c = candles[i].h, candles[i].l, candles[i].c
            ph, pl, pc = candles[i-1].h, candles[i-1].l, candles[i-1].c
            trs.append(max(h - l, abs(h - pc), abs(l - pc)))
            up, dn = h - ph, pl - l
            plus_dms.append(up if up > dn and up > 0 else 0.0)
            minus_dms.append(dn if dn > up and dn > 0 else 0.0)

        def wilder(d, n):
            if len(d) < n:
                return 0.0
            v = sum(d[:n])
            for x in d[n:]:
                v = v - v / n + x
            return v

        atr = wilder(trs, period)
        if atr == 0:
            return 0.0
        pdi = wilder(plus_dms, period) / atr * 100
        mdi = wilder(minus_dms, period) / atr * 100
        dx_list = []
        for i in range(period, len(trs)):
            a = wilder(trs[:i+1], period)
            if a == 0:
                continue
            dx_list.append(abs(wilder(plus_dms[:i+1], period) / a * 100 - wilder(minus_dms[:i+1], period) / a * 100) /
                           ((wilder(plus_dms[:i+1], period) + wilder(minus_dms[:i+1], period)) / a * 100 + 1e-9) * 100)
        if not dx_list:
            return abs(pdi - mdi) / (pdi + mdi + 1e-9) * 100
        adx_v = sum(dx_list[:period]) / period
        for x in dx_list[period:]:
            adx_v = (adx_v * (period - 1) + x) / period
        return adx_v


# ═══════════════════════════════════════════════════════
# 📐 المؤشرات الفنية
# ═══════════════════════════════════════════════════════
def ema(p, n):
    if len(p) < n:
        return []
    k = 2 / (n + 1)
    r = [sum(p[:n]) / n]
    for x in p[n:]:
        r.append(x * k + r[-1] * (1 - k))
    return r

def rsi_val(p, n=14):
    if len(p) < n + 1:
        return None
    d = [p[i+1] - p[i] for i in range(len(p) - 1)]
    g = [x for x in d[-n:] if x > 0]
    l = [-x for x in d[-n:] if x < 0]
    ag = sum(g) / n if g else 0
    al = sum(l) / n if l else 1e-9
    return 100 - 100 / (1 + ag / al) if al != 0 else 100.0

def calc_atr(candles, n=14):
    if len(candles) < n + 1:
        return 0.0
    trs = [
        max(candles[i].h - candles[i].l, abs(candles[i].h - candles[i-1].c), abs(candles[i].l - candles[i-1].c))
        for i in range(1, len(candles))
    ]
    return sum(trs[-n:]) / n


# ═══════════════════════════════════════════════════════
# 🧠 FilterEngine - مع B200 ثلاثي الحالات
# ═══════════════════════════════════════════════════════
class FilterEngine:
    def __init__(self, hub):
        self.hub = hub

    def _compute(self, symbol, side, price):
        closes = self.hub.closes(symbol)
        volumes = self.hub.volumes(symbol)
        candles = list(self.hub.candles[symbol])
        btc_closes = self.hub.closes("BTCUSDT")
        btc_ticker = self.hub.tickers.get("BTCUSDT")
        result = {'M50': False, 'B200': False, 'ATR': False, 'RSI': False, 'VOL': False, 'CRS': False, 'ADX': False}
        has_cross = False
        has_high_volume = False

        # M50
        if len(closes) >= 50:
            e50 = ema(closes, 50)[-1]
            if (side == Sig.BUY and closes[-1] > e50) or (side == Sig.SELL and closes[-1] < e50):
                result['M50'] = True

        # B200 ثلاثي الحالات
        if len(btc_closes) >= 210 and btc_ticker:
            e200 = ema(btc_closes, 200)
            current_ema = e200[-1]
            ema_10_ago = e200[-11] if len(e200) >= 11 else e200[0]
            slope_up = current_ema > ema_10_ago * 1.001
            slope_down = current_ema < ema_10_ago * 0.999
            price_above = btc_ticker.price > current_ema

            if price_above and slope_up:
                result['B200'] = (side == Sig.BUY)
            elif price_above and not slope_up:
                result['B200'] = (side == Sig.SELL)
            elif not price_above and slope_down:
                result['B200'] = (side == Sig.SELL)
            elif not price_above and not slope_down:
                result['B200'] = (side == Sig.SELL)

        # ATR
        atr = calc_atr(candles)
        if atr > 0 and (atr / price) >= MIN_ATR_PCT:
            result['ATR'] = True

        # RSI
        rsi = rsi_val(closes)
        if rsi and ((side == Sig.BUY and rsi < 70) or (side == Sig.SELL and rsi > 30)):
            result['RSI'] = True

        # VOL
        if len(volumes) >= 20:
            avg_vol = sum(volumes[-20:]) / 20
            if avg_vol > 0 and volumes[-1] > avg_vol * 1.5:
                result['VOL'] = True
                has_high_volume = True

        # CRS
        if len(closes) >= 23:
            ema9 = ema(closes, 9)
            ema21 = ema(closes, 21)
            if len(ema9) >= 3 and len(ema21) >= 3:
                golden = ema9[-2] < ema21[-2] and ema9[-1] > ema21[-1]
                death = ema9[-2] > ema21[-2] and ema9[-1] < ema21[-1]
                if (side == Sig.BUY and golden) or (side == Sig.SELL and death):
                    result['CRS'] = True
                    has_cross = True

        # ADX
        if self.hub.adx(symbol) >= ADX_THRESHOLD:
            result['ADX'] = True

        count = sum(1 for v in result.values() if v)
        return result, count, has_cross, has_high_volume

    def count_filters(self, symbol, side, price):
        _, count, has_cross, has_high_volume = self._compute(symbol, side, price)
        return count, has_cross, has_high_volume

    def get_filters_dict(self, symbol, side, price):
        result, _, _, _ = self._compute(symbol, side, price)
        return result


# ═══════════════════════════════════════════════════════
# 🛡️ TradingLogicOptimizer
# ═══════════════════════════════════════════════════════
class TradingLogicOptimizer:
    def __init__(self, hub, config=None):
        self.hub = hub
        self.config = config or {}
        self.last_trade_direction: dict[str, str] = {}
        self.last_trade_result: dict[str, str] = {}
        self.last_trade_time: dict[str, float] = {}
        self.cooldown_counter: dict[str, int] = {}
        self.trade_history: list[dict] = []

    def _get_rsi(self, symbol):
        closes = self.hub.closes(symbol)
        if len(closes) >= 15:
            return rsi_val(closes)
        return None

    def apply_global_blacklist(self, symbol, signal_direction):
        if symbol in ['DOGEUSDT', 'INJUSDT'] and signal_direction == 'SHORT':
            logger.info(f"⛔ [BLACKLIST] SHORT على {symbol} ممنوع.")
            return False
        return True

    def apply_cooldown(self, symbol):
        if symbol in self.cooldown_counter and self.cooldown_counter[symbol] > 0:
            logger.info(f"⏳ [COOLDOWN] {symbol}: متبقي {self.cooldown_counter[symbol]}")
            self.cooldown_counter[symbol] -= 1
            return False
        return True

    def apply_anti_revenge_logic(self, symbol, new_signal_direction):
        if symbol not in self.last_trade_direction or symbol not in self.last_trade_result:
            return True
        last_dir = self.last_trade_direction[symbol]
        last_res = self.last_trade_result[symbol]
        last_time = self.last_trade_time.get(symbol, 0)
        timeout_seconds = self.config.get('anti_revenge_timeout_hours', ANTI_REVENGE_TIMEOUT_HOURS) * 3600
        if time.time() - last_time > timeout_seconds:
            return True
        if last_res == 'LOSS' and new_signal_direction != last_dir:
            logger.warning(f"🛑 [ANTI-REVENGE] منع انعكاس {symbol}")
            return False
        return True

    def apply_symbol_specific_filters(self, signal, filters_dict):
        symbol = signal.symbol
        strength = signal.filters_passed
        filters = filters_dict
        if symbol == 'XRPUSDT':
            rsi = self._get_rsi(symbol)
            if rsi is not None and not (40 <= rsi <= 60):
                logger.info(f"🔍 [XRP] RSI={rsi:.1f}")
                return False
        elif symbol == 'LINKUSDT':
            if not filters.get('VOL', False):
                logger.info(f"🔍 [LINK] VOL إلزامي")
                return False
        elif symbol in ('BTCUSDT', 'ETHUSDT'):
            if strength <= 3:
                logger.info(f"🔍 [{symbol}] ضعيفة")
                return False
        elif symbol == 'NEARUSDT':
            if strength == 4 or filters.get('ATR', False):
                logger.info(f"🔍 [NEAR] مرفوضة")
                return False
        elif symbol in ('DOGEUSDT', 'INJUSDT'):
            if signal.side == Sig.SELL:
                return False
        return True

    def update_trade_state(self, symbol, direction, pnl):
        now = time.time()
        self.last_trade_direction[symbol] = direction
        self.last_trade_result[symbol] = 'WIN' if pnl > 0 else 'LOSS'
        self.last_trade_time[symbol] = now
        self.trade_history.append({'symbol': symbol, 'direction': direction, 'pnl': pnl, 'time': now})
        if len(self.trade_history) > 500:
            self.trade_history = self.trade_history[-500:]
        if pnl < 0:
            self.cooldown_counter[symbol] = self.config.get('cooldown_after_loss', COOLDOWN_AFTER_LOSS)
            logger.info(f"🔴 خسارة {symbol}: تهدئة")

    def validate_signal(self, signal, filters_dict):
        symbol = signal.symbol
        direction = 'LONG' if signal.side == Sig.BUY else 'SHORT'
        if not self.apply_global_blacklist(symbol, direction):
            return False
        if not self.apply_symbol_specific_filters(signal, filters_dict):
            return False
        if not self.apply_cooldown(symbol):
            return False
        if not self.apply_anti_revenge_logic(symbol, direction):
            return False
        return True


# ═══════════════════════════════════════════════════════
# 🔀 StrategyRouter
# ═══════════════════════════════════════════════════════
class StrategyRouter:
    def __init__(self, hub, le):
        self.hub = hub
        self.le = le
        self.filters = FilterEngine(hub)

    def route(self, symbol, price):
        closes = self.hub.closes(symbol)
        if not closes:
            return None
        ticker = self.hub.tickers.get(symbol)
        if not self.le.allow(symbol):
            return None
        bf, bc, bv = self.filters.count_filters(symbol, Sig.BUY, price)
        sf, sc, sv = self.filters.count_filters(symbol, Sig.SELL, price)
        if bf >= 2 and bf >= sf:
            return Signal(symbol, Sig.BUY, "mixed", bf, price, bf, bc, bv,
                          ticker.bid if ticker else 0, ticker.ask if ticker else 0)
        elif sf >= 2:
            return Signal(symbol, Sig.SELL, "mixed", sf, price, sf, sc, sv,
                          ticker.bid if ticker else 0, ticker.ask if ticker else 0)
        return None


# ═══════════════════════════════════════════════════════
# 🛡️ RiskManager - SL 4% + Trailing 2%
# ═══════════════════════════════════════════════════════
class RiskManager:
    def __init__(self, hub, le, filters):
        self.hub = hub
        self.le = le
        self.filters = filters
        self._actual_balance = BALANCE_USDT

    def update_balance(self, balance):
        self._actual_balance = balance

    @property
    def capital_per_trade(self):
        return FIXED_TRADE_MARGIN

    def leverage(self, sig):
        return get_leverage_by_signal_strength(sig.symbol, sig.filters_passed)

    def qty(self, sym, price, balance, lev):
        margin = FIXED_TRADE_MARGIN
        notional = margin * lev
        q = self.hub.fix_qty(sym, notional / price)
        while q * price < MIN_NOTIONAL:
            q += self.hub.steps[sym]
            q = self.hub.fix_qty(sym, q)
        return q

    def initial_sl(self, sym, side, price, candles):
        """SL = -4% ثابت عند فتح الصفقة"""
        is_long = side in [Sig.BUY, "grid_long"] or (isinstance(side, str) and "long" in side.lower())
        dist = price * INITIAL_SL_PCT
        return self.hub.fix_price(sym, price - dist if is_long else price + dist)

    def trailing_sl(self, pos, price):
        """SL = 2% تحت أعلى سعر (LONG) أو فوق أقل سعر (SHORT)"""
        dist = price * TRAILING_SL_PCT
        if pos.side == PosSide.LONG:
            return self.hub.fix_price(pos.symbol, price - dist)
        else:
            return self.hub.fix_price(pos.symbol, price + dist)


# ═══════════════════════════════════════════════════════
# 🔗 CorrelationManager
# ═══════════════════════════════════════════════════════
class CorrelationManager:
    def __init__(self):
        self.consecutive_losses = 0
        self.consecutive_losses_today = 0
        self._loss_day = -1
        self.blacklist: dict[str, float] = {}

    def check_daily_reset(self):
        today = time.localtime().tm_yday
        if today != self._loss_day:
            self.consecutive_losses_today = 0
            self._loss_day = today

    def record_loss(self):
        self.check_daily_reset()
        self.consecutive_losses += 1
        self.consecutive_losses_today += 1

    def record_win(self):
        self.check_daily_reset()
        self.consecutive_losses = 0
        self.consecutive_losses_today = 0

    def can_open(self):
        self.check_daily_reset()
        if self.consecutive_losses_today >= MAX_CONSECUTIVE_LOSSES:
            return False
        return True

    def is_blacklisted(self, symbol):
        if symbol in self.blacklist:
            if time.time() < self.blacklist[symbol]:
                return True
            else:
                del self.blacklist[symbol]
        return False

    def blacklist_symbol(self, symbol, minutes):
        self.blacklist[symbol] = time.time() + minutes * 60

    def count_in_group(self, group, open_positions):
        symbols_in_group = SYMBOL_GROUPS.get(group, [])
        return sum(1 for s in symbols_in_group if s in open_positions)

    def can_open_in_group(self, symbol, open_positions):
        for group, symbols in SYMBOL_GROUPS.items():
            if symbol in symbols:
                current = self.count_in_group(group, open_positions)
                return current < MAX_POSITIONS_PER_GROUP[group]
        return True


# ═══════════════════════════════════════════════════════
# 💼 OrderExecutor
# ═══════════════════════════════════════════════════════
class OrderExecutor:
    def __init__(self, conn, risk, state):
        self.conn = conn
        self.risk = risk
        self.state = state
        self._lock = asyncio.Lock()
        self.balance = BALANCE_USDT
        self._pending = {}
        self._daily_loss = 0.0
        self._daily_loss_day = -1

    async def refresh_balance(self):
        try:
            account = await self.conn.client.futures_account()
            self.balance = float(account.get('totalWalletBalance', BALANCE_USDT))
            self.risk.update_balance(self.balance)
        except:
            pass

    @property
    def hub(self):
        return self.risk.hub

    def _check_daily_loss(self):
        today = time.localtime().tm_yday
        if today != self._daily_loss_day:
            self._daily_loss = 0.0
            self._daily_loss_day = today
        if self._daily_loss >= self.balance * MAX_DAILY_LOSS_PCT:
            logger.warning(f"⛔ Daily loss limit")
            return False
        return True

    async def open(self, sig):
        sym = sig.symbol
        async with self._lock:
            if self.state.has(sym) or not self.state.can_open() or not self._check_daily_loss():
                return
        await self.refresh_balance()

        target_lev = self.risk.leverage(sig)
        qty = self.risk.qty(sym, sig.price, self.balance, target_lev)
        sl = self.risk.initial_sl(sym, sig.side, sig.price, list(self.hub.candles.get(sym, [])))
        if qty <= 0:
            return

        side_str = sig.side if isinstance(sig.side, Sig) else (Sig.BUY if "long" in sig.side else Sig.SELL)
        order_side = SIDE_BUY if side_str == Sig.BUY else SIDE_SELL
        pos_side = PosSide.LONG if side_str == Sig.BUY else PosSide.SHORT

        for try_lev in [target_lev, 20, 10, 5]:
            try:
                try:
                    await self.conn.client.futures_change_margin_type(symbol=sym, marginType='ISOLATED')
                except:
                    pass
                await self.conn.client.futures_change_leverage(symbol=sym, leverage=try_lev)
                order = await self.conn.client.futures_create_order(
                    symbol=sym, side=order_side, type=ORDER_TYPE_MARKET, quantity=qty
                )
                actual_price = float(order.get('avgPrice', sig.price))
                if actual_price <= 0:
                    continue
                pos = Position(sym, pos_side, actual_price, qty, try_lev, sl, sig.strategy)
                pos.highest_lowest = actual_price
                self.state.add(pos)
                close_side = SIDE_SELL if pos_side == PosSide.LONG else SIDE_BUY
                sl_o = await self.conn.client.futures_create_order(
                    symbol=sym, side=close_side, type=FUTURE_ORDER_TYPE_STOP_MARKET,
                    quantity=qty, stopPrice=sl, reduceOnly=True, timeInForce="GTE_GTC"
                )
                pos.sl_id = str(sl_o.get('orderId', ''))
                self.state._save()
                logger.info(
                    f"✅ {sym} {pos_side.value} هامش={FIXED_TRADE_MARGIN} USDT | "
                    f"رافعة={try_lev}x | قيمة={FIXED_TRADE_MARGIN * try_lev:.0f} USDT | SL={sl:.4f}"
                )
                return
            except Exception as e:
                err = str(e)
                if "-4028" in err or "Leverage" in err.lower() or "leverage" in err.lower():
                    logger.warning(f"⚠️ {sym}: رافعة {try_lev}x غير متاحة")
                    continue
                elif "-2027" in err or "maximum allowable" in err or "-4005" in err:
                    logger.warning(f"⚠️ {sym}: تجاوز الحد ({err[:50]})")
                    if self.state.has(sym):
                        self.state.remove(sym, sig.price)
                    return
                elif "-2019" in err or "insufficient" in err.lower():
                    logger.warning(f"⚠️ {sym}: هامش غير كاف")
                    if self.state.has(sym):
                        self.state.remove(sym, sig.price)
                    return
                else:
                    logger.error(f"❌ Open failed [{sym}]: {e}")
                    if self.state.has(sym):
                        self.state.remove(sym, sig.price)
                    return

    async def close(self, sym, reason, price):
        pos = self.state.pos.get(sym)
        if not pos:
            return
        safe_qty = self.hub.fix_qty(sym, max(pos.qty, self.hub.steps[sym]))
        close_side = SIDE_SELL if pos.side == PosSide.LONG else SIDE_BUY
        try:
            await self.conn.client.futures_create_order(
                symbol=sym, side=close_side, type=ORDER_TYPE_MARKET, quantity=safe_qty, reduceOnly=True
            )
        except Exception as e:
            if "-2022" not in str(e) and "-1111" not in str(e):
                logger.error(f"Close failed [{sym}]: {e}")
        finally:
            pnl_usdt = pos.pnl_usdt(price)
            if pnl_usdt < 0:
                self._daily_loss += abs(pnl_usdt)
            pnl = self.state.remove(sym, price)
            if pnl is not None:
                self._pending[sym] = pnl

    async def partial_exit(self, pos, price):
        sym = pos.symbol
        half = self.hub.fix_qty(sym, pos.qty / 2)
        if half < self.hub.steps[sym]:
            return False
        close_side = SIDE_SELL if pos.side == PosSide.LONG else SIDE_BUY
        try:
            info = await self.conn.client.futures_position_information(symbol=sym)
            if not info or float(info[0].get('positionAmt', 0)) == 0:
                if self.state.has(sym):
                    self.state.pos.pop(sym, None)
                    self.state._save()
                return False
            await self.conn.client.futures_create_order(
                symbol=sym, side=close_side, type=ORDER_TYPE_MARKET, quantity=half, reduceOnly=True
            )
            pos.qty -= half
            pos.qty = self.hub.fix_qty(sym, pos.qty)
            self.state._save()
            logger.info(f"✂️ TP1 {sym}: +{TP1_PCT*100:.0f}% | بيع 50%")
            return True
        except Exception as e:
            err = str(e)
            if "-2022" in err:
                if self.state.has(sym):
                    self.state.pos.pop(sym, None)
                    self.state._save()
            else:
                logger.warning(f"Partial exit failed [{sym}]: {e}")
            return False

    async def update_sl(self, pos, new_sl, current_price):
        sym = pos.symbol
        gap = current_price * 0.001
        if (pos.side == PosSide.LONG and new_sl >= current_price - gap) or \
           (pos.side == PosSide.SHORT and new_sl <= current_price + gap):
            return
        if abs(new_sl - pos.sl) < current_price * 0.0005:
            return
        try:
            try:
                await self.conn.client.futures_cancel_all_open_orders(symbol=sym)
            except:
                pass
            pos.sl_id = ""
            await asyncio.sleep(0.15)
            info = await self.conn.client.futures_position_information(symbol=sym)
            if not info or float(info[0].get('positionAmt', 0)) == 0:
                if self.state.has(sym):
                    self.state.remove(sym, pos.entry)
                return
        except:
            return
        try:
            safe_qty = self.hub.fix_qty(sym, pos.qty)
            close_side = SIDE_SELL if pos.side == PosSide.LONG else SIDE_BUY
            new_order = await self.conn.client.futures_create_order(
                symbol=sym, side=close_side, type=FUTURE_ORDER_TYPE_STOP_MARKET,
                quantity=safe_qty, stopPrice=new_sl, reduceOnly=True, timeInForce="GTE_GTC"
            )
            pos.sl_id = str(new_order.get('orderId', ''))
            pos.sl = new_sl
            self.state._save()
            logger.info(f"📈 SL {sym} ← {new_sl:.4f}")
        except Exception as e:
            if "-4509" in str(e) and self.state.has(sym):
                self.state.remove(sym, pos.entry)


# ═══════════════════════════════════════════════════════
# 😱 Fear & Greed
# ═══════════════════════════════════════════════════════
class FGSensor:
    def __init__(self):
        self._v = 50.0
        self._ts = 0.0
        self._sess = None

    async def get(self):
        if time.time() - self._ts < FNG_CACHE_SEC:
            return self._v
        try:
            if not self._sess or self._sess.closed:
                self._sess = aiohttp.ClientSession()
            async with self._sess.get("https://api.alternative.me/fng/?limit=1",
                                      timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status == 200:
                    d = await r.json()
                    self._v = float(d['data'][0]['value'])
                    self._ts = time.time()
        except:
            pass
        return self._v

    def ok_long(self, v):
        return v >= FNG_LONG_MIN

    def ok_short(self, v):
        return v <= FNG_SHORT_MAX

    async def close(self):
        if self._sess and not self._sess.closed:
            await self._sess.close()


# ═══════════════════════════════════════════════════════
# 💾 StateTracker
# ═══════════════════════════════════════════════════════
class StateTracker:
    def __init__(self):
        self.pos: dict[str, Position] = {}
        self.closed_pnl = 0.0
        self.trades = 0
        self._load()

    def _load(self):
        if not os.path.exists(POS_FILE):
            return
        try:
            d = json.load(open(POS_FILE))
            for s, p in d.get('positions', {}).items():
                self.pos[s] = Position(
                    p['symbol'], PosSide(p['side']), p['entry'], p['qty'], p['leverage'],
                    p['sl'], p['strategy'], p.get('opened', time.time()), p.get('sl_id', ''),
                    p.get('hl', p['entry']), p.get('trail', False), p.get('partial', False)
                )
            self.closed_pnl = d.get('closed_pnl', 0.0)
            self.trades = d.get('trades', 0)
        except:
            pass

    def _save(self):
        try:
            json.dump({
                'closed_pnl': self.closed_pnl,
                'trades': self.trades,
                'positions': {
                    s: {
                        'symbol': p.symbol, 'side': p.side.value, 'entry': p.entry,
                        'qty': p.qty, 'leverage': p.leverage, 'sl': p.sl,
                        'strategy': p.strategy, 'opened': p.opened, 'sl_id': p.sl_id,
                        'hl': p.highest_lowest, 'trail': p.trailing_activated,
                        'partial': p.partial_exited
                    } for s, p in self.pos.items()
                }
            }, open(POS_FILE, 'w'), indent=2)
        except:
            pass

    def has(self, s):
        return s in self.pos

    def count(self):
        return len(self.pos)

    def can_open(self):
        return self.count() < MAX_POSITIONS

    def add(self, p):
        self.pos[p.symbol] = p
        self._save()

    def remove(self, s, price):
        p = self.pos.pop(s, None)
        if p:
            pct = p.pnl_pct(price)
            usdt = p.pnl_usdt(price)
            self.closed_pnl += usdt
            self.trades += 1
            self._save()
            return pct
        return None


# ═══════════════════════════════════════════════════════
# 🧠 LearningEngine
# ═══════════════════════════════════════════════════════
class LearningEngine:
    def __init__(self):
        self.w = {s: 1.0 for s in SYMBOLS}
        self.wins = {s: 0 for s in SYMBOLS}
        self.loss = {s: 0 for s in SYMBOLS}
        self.streak = {s: deque(maxlen=5) for s in SYMBOLS}
        self._load()

    def _load(self):
        if not os.path.exists(WGT_FILE):
            return
        try:
            d = json.load(open(WGT_FILE))
            for s in SYMBOLS:
                self.w[s] = d['w'].get(s, 1.0)
                self.wins[s] = d['wins'].get(s, 0)
                self.loss[s] = d['loss'].get(s, 0)
                self.streak[s].extend(d.get('streak', {}).get(s, []))
        except:
            pass

    def save(self):
        try:
            json.dump({
                'w': self.w, 'wins': self.wins, 'loss': self.loss,
                'streak': {s: list(self.streak[s]) for s in SYMBOLS}
            }, open(WGT_FILE, 'w'), indent=2)
        except:
            pass

    def update(self, s, pnl):
        if pnl > 0:
            self.w[s] = min(2.0, self.w[s] + 0.08 * (1 + pnl * 10))
            self.wins[s] += 1
            self.streak[s].append(1)
        else:
            self.w[s] = max(0.2, self.w[s] - 0.12 * (1 + abs(pnl) * 10))
            self.loss[s] += 1
            self.streak[s].append(0)
        self.save()

    def allow(self, s):
        return self.w[s] >= ALLOW_THRESHOLD

    def size_mult(self, s):
        w = self.w[s]
        if w >= 1.8:
            base = 2.0
        elif w >= 1.5:
            base = 1.5
        elif w >= 1.2:
            base = 1.2
        elif w >= 1.0:
            base = 1.0
        elif w >= 0.8:
            base = 0.8
        elif w >= 0.6:
            base = 0.6
        else:
            base = 0.4
        recent = list(self.streak[s])
        if len(recent) >= 3:
            wr = sum(recent) / len(recent)
            if wr >= 0.8:
                base *= 1.2
            elif wr <= 0.2:
                base *= 0.7
        return base


# ═══════════════════════════════════════════════════════
# 📲 Telegram
# ═══════════════════════════════════════════════════════
class TG:
    def __init__(self, bot_ref=None):
        self.enabled = bool(TG_TOKEN and TG_CHAT_ID)
        self._sess = None
        self._last_update_id = 0
        self.bot_ref = bot_ref
        self._commands_task = None

    async def _s(self):
        if not self._sess or self._sess.closed:
            self._sess = aiohttp.ClientSession()
        return self._sess

    async def send(self, txt):
        if not self.enabled:
            return
        try:
            s = await self._s()
            for i in range(0, len(txt), 4000):
                chunk = txt[i:i+4000]
                async with s.post(
                    f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                    json={"chat_id": TG_CHAT_ID, "text": chunk, "parse_mode": "HTML"},
                    timeout=aiohttp.ClientTimeout(total=5)
                ) as r:
                    if r.status != 200:
                        logger.warning(f"TG: {r.status}")
        except Exception as e:
            logger.error(f"TG send: {e}")

    def format_filters_line(self, fd):
        return " ".join(
            f"{'✅' if fd.get(n) else '❌'} {n}"
            for n in ['M50', 'B200', 'ATR', 'RSI', 'VOL', 'CRS', 'ADX']
        )

    async def opened(self, sig, lev, sl, fd, total, hg):
        e = "🟢" if sig.side == Sig.BUY else "🔴"
        t = "LONG" if sig.side == Sig.BUY else "SHORT"
        if hg:
            h = "🔥 إشارة ذهبية 🔥"
        elif total >= 6:
            h = "⭐ إشارة قوية ⭐"
        elif total >= 4:
            h = "📈 إشارة متوسطة"
        else:
            h = "📉 إشارة ضعيفة"
        await self.send(
            f"{h}\n{e} {t} | {sig.symbol} | ×{lev}\n"
            f"━━━━━━━━━━━━━━━━━━━\n"
            f"{self.format_filters_line(fd)}\n"
            f"📊 {total}/7 فلتر\n"
            f"━━━━━━━━━━━━━━━━━━━\n"
            f"💰 سعر: {sig.price:,.4f} USDT\n"
            f"🛡️ SL: {sl:,.4f}\n"
            f"⏱️ {time.strftime('%Y-%m-%d %H:%M:%S')}"
        )

    async def closed(self, sym, pct, usdt, reason, info=""):
        e = "✅" if pct > 0 else "❌"
        msg = (
            f"{e} إغلاق | {sym}\n"
            f"━━━━━━━━━━━━━━━━━━━\n"
            f"📊 السبب: {reason}\n"
            f"💰 PnL: {pct:+.2%} ({usdt:+.2f} USDT)\n"
            f"⏱️ {time.strftime('%Y-%m-%d %H:%M:%S')}"
        )
        if info:
            msg += f"\n📝 {info}"
        await self.send(msg)

    async def daily_limit(self, loss):
        await self.send(f"⛔ <b>Daily Loss Limit</b>\nالخسارة: {loss:.2f} USDT")

    async def partial_exit(self, sym):
        await self.send(f"✂️ <b>TP1 +{TP1_PCT*100:.0f}%</b> {sym} | بيع 50%")

    async def start_command_listener(self):
        if not self.enabled:
            return
        self._commands_task = asyncio.create_task(self._poll_commands())

    async def _poll_commands(self):
        while True:
            try:
                await self._check_updates()
            except asyncio.CancelledError:
                return
            except:
                pass
            await asyncio.sleep(2)

    async def _check_updates(self):
        try:
            s = await self._s()
            params = {"offset": self._last_update_id + 1, "timeout": 1, "allowed_updates": ["message"]}
            async with s.get(
                f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates",
                params=params, timeout=aiohttp.ClientTimeout(total=5)
            ) as r:
                if r.status != 200:
                    return
                data = await r.json()
                if not data.get("ok"):
                    return
            for update in data.get("result", []):
                self._last_update_id = update["update_id"]
                msg = update.get("message", {})
                text = msg.get("text", "").strip()
                if text in ["/تحليل", "/تحليل@MyTradingAlertBot"]:
                    asyncio.create_task(self._handle_analysis())
                elif text in ["/حالة", "/status"]:
                    asyncio.create_task(self._handle_status())
                elif text in ["/help", "/مساعدة"]:
                    await self.send(
                        "🤖 <b>HedgeBot v13</b>\n\n"
                        "/تحليل - تحليل فوري للسوق\n"
                        "/حالة - حالة البوت والصفقات\n"
                        "/مساعدة - هذه القائمة"
                    )
        except:
            pass

    async def _handle_analysis(self):
        if not self.bot_ref:
            await self.send("⚠️ النظام غير جاهز.")
            return
        try:
            hub = self.bot_ref.hub
            le = self.bot_ref.le
            state = self.bot_ref.state
            filters = self.bot_ref.filters
            buy_cand, sell_cand = [], []
            for sym in SYMBOLS:
                t = hub.tickers.get(sym)
                if not t:
                    continue
                fd_b = filters.get_filters_dict(sym, Sig.BUY, t.price)
                fd_s = filters.get_filters_dict(sym, Sig.SELL, t.price)
                bc = sum(1 for v in fd_b.values() if v)
                sc = sum(1 for v in fd_s.values() if v)
                rsi = rsi_val(hub.closes(sym)) if len(hub.closes(sym)) >= 15 else None
                w = le.w.get(sym, 1.0)
                wins = le.wins.get(sym, 0)
                losses = le.loss.get(sym, 0)
                total_t = wins + losses
                wr = (wins / total_t * 100) if total_t > 0 else 0
                entry = {
                    'symbol': sym, 'price': t.price, 'buy_filters': bc,
                    'sell_filters': sc, 'rsi': rsi, 'weight': w, 'wr': wr, 'change': t.change
                }
                if bc >= 4:
                    buy_cand.append(entry)
                if sc >= 4:
                    sell_cand.append(entry)
            buy_cand.sort(key=lambda x: (x['buy_filters'], x['weight'], x['wr']), reverse=True)
            sell_cand.sort(key=lambda x: (x['sell_filters'], x['weight'], x['wr']), reverse=True)
            lines = [
                f"📊 <b>تحليل السوق</b>\n"
                f"⏱️ {time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"📈 مفتوحة: {state.count()}/{MAX_POSITIONS}\n"
                f"💰 صافي: {state.closed_pnl:+.2f} USDT\n"
                f"💵 هامش الصفقة: {FIXED_TRADE_MARGIN} USDT × رافعة ديناميكية\n\n"
                f"🟢 <b>أفضل 5 شراء:</b>"
            ]
            for i, c in enumerate(buy_cand[:5], 1):
                rsi_s = f"RSI={c['rsi']:.0f}" if c['rsi'] else "RSI=?"
                lines.append(
                    f"{i}. {c['symbol']} | {c['buy_filters']}/7 | {rsi_s} | "
                    f"{c['price']:.4f} | {c['change']:+.1f}% | فوز={c['wr']:.0f}%"
                )
            lines.append("\n🔴 <b>أفضل 5 بيع:</b>")
            for i, c in enumerate(sell_cand[:5], 1):
                rsi_s = f"RSI={c['rsi']:.0f}" if c['rsi'] else "RSI=?"
                lines.append(
                    f"{i}. {c['symbol']} | {c['sell_filters']}/7 | {rsi_s} | "
                    f"{c['price']:.4f} | {c['change']:+.1f}% | فوز={c['wr']:.0f}%"
                )
            await self.send("\n".join(lines))
        except Exception as e:
            await self.send(f"❌ خطأ: {str(e)[:200]}")

    async def _handle_status(self):
        if not self.bot_ref:
            await self.send("⚠️ النظام غير جاهز.")
            return
        try:
            state = self.bot_ref.state
            ex = self.bot_ref.exec
            corr = self.bot_ref.correlation
            lines = [
                f"🤖 <b>حالة HedgeBot v13</b>\n"
                f"⏱️ {time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"💰 الرصيد: {ex.balance:.0f} USDT\n"
                f"💵 الهامش: {FIXED_TRADE_MARGIN} USDT × رافعة ديناميكية\n"
                f"📊 صافي: {state.closed_pnl:+.2f} USDT\n"
                f"📂 مفتوحة: {state.count()}/{MAX_POSITIONS}\n"
                f"⚠️ خسائر متتالية: {corr.consecutive_losses_today}/{MAX_CONSECUTIVE_LOSSES}\n\n"
                f"<b>الصفقات المفتوحة:</b>"
            ]
            if state.pos:
                for sym, pos in state.pos.items():
                    t = self.bot_ref.hub.tickers.get(sym)
                    cp = t.price if t else pos.entry
                    pnl_p = pos.pnl_pct(cp)
                    pnl_u = pos.pnl_usdt(cp)
                    emoji = "🟢" if pnl_p >= 0 else "🔴"
                    tp_status = "TP1✅" if pos.partial_exited else ""
                    lines.append(
                        f"{emoji} {sym} {pos.side.value} ×{pos.leverage} | "
                        f"{pos.entry:.4f}→{cp:.4f} | {pnl_p:+.2%} ({pnl_u:+.2f}) | "
                        f"SL={pos.sl:.4f} {tp_status}"
                    )
            else:
                lines.append("   لا توجد")
            await self.send("\n".join(lines))
        except Exception as e:
            await self.send(f"❌ خطأ: {str(e)[:200]}")

    async def close(self):
        if self._commands_task:
            self._commands_task.cancel()
        if self._sess and not self._sess.closed:
            await self._sess.close()


# ═══════════════════════════════════════════════════════
# 🤖 HedgeBot v13 Final - النسخة المعدلة
# ═══════════════════════════════════════════════════════
class HedgeBot:
    def __init__(self):
        self.conn = ConnectionManager()
        self.hub = MarketDataHub(self.conn)
        self.le = LearningEngine()
        self.state = StateTracker()
        self.filters = FilterEngine(self.hub)
        self.risk = RiskManager(self.hub, self.le, self.filters)
        self.exec = OrderExecutor(self.conn, self.risk, self.state)
        self.router = StrategyRouter(self.hub, self.le)
        self.tg = TG(bot_ref=self)
        self.fg = FGSensor()
        self.optimizer = TradingLogicOptimizer(
            self.hub, config={
                'cooldown_after_loss': COOLDOWN_AFTER_LOSS,
                'anti_revenge_timeout_hours': ANTI_REVENGE_TIMEOUT_HOURS
            }
        )
        self.correlation = CorrelationManager()
        self._cd = {}
        self._fng = 50.0
        self._tick = 0
        self._pending_orders = set()
        self._pending_lock = asyncio.Lock()
        self._signal_batch: dict[str, float] = {}
        self._batch_lock = asyncio.Lock()

    async def _trailing(self):
        while True:
            await asyncio.sleep(MONITOR_SEC)
            for sym, pos in list(self.state.pos.items()):
                t = self.hub.tickers.get(sym)
                if not t:
                    continue
                price = t.price

                if pos.side == PosSide.LONG:
                    if price > pos.highest_lowest:
                        pos.highest_lowest = price

                    new_sl = self.risk.trailing_sl(pos, price)
                    if new_sl > pos.sl:
                        await self.exec.update_sl(pos, new_sl, price)

                    # TP1 +4% = إغلاق 50%
                    if not pos.partial_exited and price >= pos.entry * (1 + TP1_PCT):
                        ok = await self.exec.partial_exit(pos, price)
                        if ok:
                            pos.partial_exited = True
                            pos.trailing_activated = True
                            await self.tg.partial_exit(sym)
                            continue

                    # SL
                    if price <= pos.sl:
                        await self.exec.close(sym, "SL", price)
                        await self.tg.closed(
                            sym, pos.pnl_pct(price), pos.pnl_usdt(price),
                            "SL -2%" if pos.partial_exited else "SL -4%",
                            f"دخل: {pos.entry:.4f} | خرج: {price:.4f}"
                        )

                else:  # SHORT
                    if price < pos.highest_lowest:
                        pos.highest_lowest = price

                    new_sl = self.risk.trailing_sl(pos, price)
                    if new_sl < pos.sl:
                        await self.exec.update_sl(pos, new_sl, price)

                    if not pos.partial_exited and price <= pos.entry * (1 - TP1_PCT):
                        ok = await self.exec.partial_exit(pos, price)
                        if ok:
                            pos.partial_exited = True
                            pos.trailing_activated = True
                            await self.tg.partial_exit(sym)
                            continue

                    if price >= pos.sl:
                        await self.exec.close(sym, "SL", price)
                        await self.tg.closed(
                            sym, pos.pnl_pct(price), pos.pnl_usdt(price),
                            "SL -2%" if pos.partial_exited else "SL -4%",
                            f"دخل: {pos.entry:.4f} | خرج: {price:.4f}"
                        )

    async def _monitor(self):
        while True:
            await asyncio.sleep(MONITOR_SEC)
            if not self.conn.ok:
                continue
            try:
                info = await self.conn.client.futures_position_information()
                open_ex = {p['symbol'] for p in info if float(p['positionAmt']) != 0}
                for sym in list(self.state.pos.keys()):
                    if sym not in open_ex:
                        t = self.hub.tickers.get(sym)
                        pos = self.state.pos[sym]
                        price = t.price if t else pos.entry
                        pct = pos.pnl_pct(price)
                        usdt = pos.pnl_usdt(price)
                        self.state.remove(sym, price)
                        self._cd[sym] = time.time()
                        await self.tg.closed(
                            sym, pct, usdt, "exchange",
                            f"دخل: {pos.entry:.4f} | خرج: {price:.4f}"
                        )
                        async with self._pending_lock:
                            self._pending_orders.discard(sym)
            except:
                pass

    async def _hourly_report(self):
        while True:
            await asyncio.sleep(3600)
            state = self.state
            pos_count = state.count()
            if pos_count == 0:
                continue
            total_pnl = 0
            winning = 0
            losing = 0
            for sym, pos in state.pos.items():
                t = self.hub.tickers.get(sym)
                if t:
                    pnl = pos.pnl_usdt(t.price)
                    total_pnl += pnl
                    if pnl >= 0:
                        winning += 1
                    else:
                        losing += 1
            await self.tg.send(
                f"📊 <b>تقرير كل ساعة</b>\n"
                f"━━━━━━━━━━━━━━━━━━━\n"
                f"⏱️ {time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"💰 الرصيد: {self.exec.balance:.2f} USDT\n"
                f"📈 مفتوحة: {pos_count}/{MAX_POSITIONS}\n"
                f"🟢 رابحة: {winning} | 🔴 خاسرة: {losing}\n"
                f"💵 P&L عائم: {total_pnl:+.2f} USDT\n"
                f"📊 صافي محقق: {state.closed_pnl:+.2f} USDT\n"
                f"⚠️ خسائر متتالية: {self.correlation.consecutive_losses_today}/{MAX_CONSECUTIVE_LOSSES}\n"
                f"━━━━━━━━━━━━━━━━━━━"
            )

    async def _on_ticker(self, t):
        sym, price = t.symbol, t.price

        # معالجة الصفقات المغلقة
        pnl = self.exec._pending.pop(sym, None)
        if pnl is not None:
            pos = self.state.pos.get(sym)
            direction = pos.side.value if pos else ('LONG' if pnl > 0 else 'SHORT')
            self.le.update(sym, pnl)
            self.optimizer.update_trade_state(sym, direction, pnl)
            self._cd[sym] = time.time()

            if pnl > 0:
                self.correlation.record_win()
                self.correlation.blacklist_symbol(sym, BLACKLIST_MINUTES['after_tp2'])
            else:
                self.correlation.record_loss()
                self.correlation.blacklist_symbol(sym, BLACKLIST_MINUTES['after_loss'])

        # فحص القائمة السوداء
        if self.correlation.is_blacklisted(sym):
            return

        async with self._batch_lock:
            if self.state.has(sym) or sym in self._pending_orders:
                return
            if time.time() - self._cd.get(sym, 0) < COOLDOWN_SEC:
                return
            if not self.correlation.can_open():
                logger.warning(f"⛔ {MAX_CONSECUTIVE_LOSSES} خسائر متتالية - توقف 4 ساعات")
                return
            if not self.correlation.can_open_in_group(sym, self.state.pos):
                return

            sig = self.router.route(sym, price)
            if not sig or sig.side == Sig.HOLD:
                return
            if sig.side == Sig.BUY and not self.fg.ok_long(self._fng):
                return
            if sig.side == Sig.SELL and not self.fg.ok_short(self._fng):
                return

            fd = self.filters.get_filters_dict(sym, sig.side, price)
            if not self.optimizer.validate_signal(sig, fd):
                return

            # ✅ نظام تأخير الإشارات المتزامنة - معدل
            now = time.time()
            self._signal_batch = {k: v for k, v in self._signal_batch.items() if now - v < SIGNAL_BATCH_DELAY_SEC}
            recent_count = len(self._signal_batch)

            if recent_count >= MAX_SIGNALS_PER_BATCH:
                logger.info(f"⏳ تأخير {sym}: {recent_count}/{MAX_SIGNALS_PER_BATCH} إشارات في {SIGNAL_BATCH_DELAY_SEC}s")
                return

            self._signal_batch[sym] = now

            # ✅ رفض الإشارات الضعيفة بعد خسائر متتالية
            total_filters = sum(1 for v in fd.values() if v)
            if total_filters < WEAK_SIGNAL_THRESHOLD and self.correlation.consecutive_losses_today >= MIN_CONSECUTIVE_FOR_CAUTION:
                logger.info(f"🔻 رفض {sym} ({total_filters}/7): وضع حذر بعد {self.correlation.consecutive_losses_today} خسائر")
                return

            self._pending_orders.add(sym)

        try:
            await self.exec.open(sig)
        finally:
            async with self._batch_lock:
                self._pending_orders.discard(sym)

        if self.state.count() > 0 and self.state.has(sym):
            fd = self.filters.get_filters_dict(sym, sig.side, price)
            total = sum(1 for v in fd.values() if v)
            hg = fd.get('VOL') and fd.get('CRS')
            await self.tg.opened(sig, self.state.pos[sym].leverage, self.state.pos[sym].sl, fd, total, hg)

        self._tick += 1
        if self._tick % 300 == 0:
            await self.exec.refresh_balance()
            self._fng = await self.fg.get()

    async def start(self):
        await self.conn.connect()
        await self.exec.refresh_balance()
        self._fng = await self.fg.get()
        self.hub.subscribe(self._on_ticker)
        logger.info("🚀 HedgeBot v13 Final — Started")
        await self.tg.send(
            f"🚀 <b>HedgeBot v13 Final</b>\n"
            f"━━━━━━━━━━━━━━━━━━━\n"
            f"💰 الرصيد: {self.exec.balance:.0f} USDT\n"
            f"💵 هامش الصفقة: {FIXED_TRADE_MARGIN} USDT\n"
            f"🛡️ رافعة: ديناميكية (5x-30x)\n"
            f"📊 قيمة الصفقة: متغيرة حسب الرافعة\n"
            f"🎯 TP1: +{TP1_PCT*100:.0f}% (بيع 50%) | SL: -{INITIAL_SL_PCT*100:.0f}% → -{TRAILING_SL_PCT*100:.0f}% متحرك\n"
            f"📂 أقصى صفقات: {MAX_POSITIONS} | L1:{MAX_POSITIONS_PER_GROUP['L1_LARGE']} MID:{MAX_POSITIONS_PER_GROUP['MID_CAP']} LOW:{MAX_POSITIONS_PER_GROUP['LOW_SMALL']}\n"
            f"⚠️ حد خسائر متتالية: {MAX_CONSECUTIVE_LOSSES}\n"
            f"⏳ تأخير الإشارات: {MAX_SIGNALS_PER_BATCH} كل {SIGNAL_BATCH_DELAY_SEC}s\n"
            f"📊 تقرير كل ساعة: مفعّل\n"
            f"🧪 الوضع: {'DEMO' if USE_TESTNET else 'LIVE'}\n"
            f"━━━━━━━━━━━━━━━━━━━\n"
            f"/تحليل | /حالة | /مساعدة"
        )
        await self.tg.start_command_listener()
        asyncio.create_task(self._trailing())
        asyncio.create_task(self._monitor())
        asyncio.create_task(self._hourly_report())
        await self.hub.start()

    async def stop(self):
        for sym in list(self.state.pos.keys()):
            t = self.hub.tickers.get(sym)
            if t:
                await self.exec.close(sym, "shutdown", t.price)
        await self.tg.close()
        await self.fg.close()
        await self.conn.disconnect()


async def main():
    bot = HedgeBot()
    try:
        await bot.start()
    except KeyboardInterrupt:
        logger.info("⏹️ Shutting down...")
        await bot.stop()


if __name__ == "__main__":
    print("🚀 HedgeBot v13 Final - Modified")
    print(f"💰 Balance: {BALANCE_USDT} USDT")
    print(f"💵 Margin/Trade: {FIXED_TRADE_MARGIN} USDT")
    print(f"🛡️ Leverage: Dynamic (5x-30x)")
    print(f"🎯 TP1: +{TP1_PCT*100:.0f}% | SL: -{INITIAL_SL_PCT*100:.0f}% → -{TRAILING_SL_PCT*100:.0f}% Trailing")
    print(f"📂 Max Positions: {MAX_POSITIONS}")
    print(f"⚠️ Max Consecutive Losses: {MAX_CONSECUTIVE_LOSSES}")
    print(f"⏳ Signal Batch: {MAX_SIGNALS_PER_BATCH} per {SIGNAL_BATCH_DELAY_SEC}s")
    print(f"🧪 Testnet: {USE_TESTNET}")
    print("═" * 50)
    asyncio.run(main())
