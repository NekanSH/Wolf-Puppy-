"""
Wolf Puppy — Market Scanner
════════════════════════════
НЕ торгует. Только наблюдает и пишет в CSV.

На каждой закрытой свече записывает ~30 признаков.
Через 1,2,3,5 свечей дописывает реальные исходы.

CSV потом анализируем: при каких признаках цена
реально ходила на 0.25%+ ?
"""
from __future__ import annotations
import csv, os, time
from collections import deque, defaultdict
from dataclasses import dataclass, field
from typing import Optional
import config_puppy as cfg
from indicators import SymbolState, Candle

# ── Заголовок CSV ─────────────────────────────────────────────
HEADER = [
    # Идентификация
    "ts", "symbol", "candle_id", "hour_utc", "price",

    # Свеча
    "open", "high", "low", "close", "volume",
    "body_ratio",       # тело / диапазон
    "wick_up_ratio",    # верхний хвост / диапазон
    "wick_down_ratio",  # нижний хвост / диапазон
    "is_green",         # 1=зелёная, 0=красная

    # EMAs
    "close_vs_ema5_pct",    # % отклонение цены от EMA5
    "close_vs_ema15_pct",   # % отклонение цены от EMA15
    "ema5_vs_ema15_pct",    # % разница EMA5 и EMA15
    "ema5_rising",          # EMA5 растёт vs прошлая свеча

    # RSI
    "rsi",

    # VWAP
    "close_vs_vwap_pct",    # % отклонение от VWAP

    # Объём
    "vol_ratio",            # объём / средний объём
    "vol_trend_3c",         # объём растёт? 1/0/-1

    # Delta (orderflow свечи)
    "delta_ratio",          # (buy-sell)/(buy+sell)  +1.0..-1.0
    "buy_vol",
    "sell_vol",

    # Momentum
    "momentum_3c_pct",      # изменение цены за 3 свечи %
    "momentum_accel",       # ускорение моментума 1/0/-1

    # Density (агрегат из 24 признаков)
    "density",

    # Orderbook (топ-5 и топ-10 раздельно)
    "imbalance_top5",       # bid_vol/ask_vol топ-5
    "imbalance_top10",      # bid_vol/ask_vol топ-10
    "spread_pct",           # (ask1-bid1)/mid %

    # Tick velocity
    "velocity",             # текущее окно / предыдущее
    "net_delta_5s",         # чистая дельта за 5 сек

    # Контекст рынка
    "btc_trend",            # UP/WEAK/DOWN
    "btc_ema5_dist_pct",    # % BTC цены от EMA5
    "all_green",            # все 4 символа зелёные 1/0
    "all_red",              # все 4 символа красные 1/0
    "green_count",          # сколько зелёных из 4

    # Статистика сделок (tick trades за свечу)
    "trade_count",          # количество тиков за свечу
    "avg_trade_size",       # средний размер сделки

    # Исходы (заполняются через N свечей)
    "ret_1c_pct",           # возврат через 1 свечу %
    "ret_2c_pct",
    "ret_3c_pct",
    "ret_5c_pct",
    "max_up_3c_pct",        # максимальный рост за 3 свечи
    "max_down_3c_pct",      # максимальное падение за 3 свечи
    "reached_025",          # достигла 0.25% в любую сторону
    "reached_050",          # достигла 0.50%
]

MAX_OUTCOME = max(cfg.OUTCOME_CANDLES)  # 5

@dataclass
class PendingRow:
    """Строка CSV ожидающая дозаполнения исходов."""
    symbol:     str
    candle_id:  int
    entry_price: float
    data:       dict      # все уже известные поля
    # Буфер цен после входа: (high, low, close) per candle
    future:     list = field(default_factory=list)


class PuppyEngine:
    def __init__(self):
        all_s = list(cfg.SYMBOLS)
        if cfg.BTC_SYMBOL not in all_s:
            all_s.append(cfg.BTC_SYMBOL)

        self.states: dict[str, SymbolState] = {s: SymbolState(s) for s in all_s}

        # BTC контекст
        self.btc_trend    = "UNKNOWN"
        self.btc_ema5     = 0.0
        self.btc_price    = 0.0
        self._btc_ema5_prev = 0.0
        self._btc_prices: deque = deque(maxlen=7)

        # Pending rows ожидающие исходов: symbol → deque[PendingRow]
        self._pending: dict[str, deque] = defaultdict(deque)

        # Счётчики тиков за свечу
        self._tick_count:    dict[str, int]   = defaultdict(int)
        self._tick_vol_sum:  dict[str, float] = defaultdict(float)

        # Последние свечи для all_green/all_red
        self._last_green: dict[str, bool] = {}

        self.total_rows = 0
        self.t0 = time.monotonic()

        self._init_csv()

    def _init_csv(self):
        if not os.path.exists(cfg.CSV_FILE):
            with open(cfg.CSV_FILE, "w", newline="") as f:
                csv.writer(f).writerow(HEADER)
            print(f"[PUPPY] CSV создан: {cfg.CSV_FILE}")
        else:
            # Считаем уже записанные строки
            with open(cfg.CSV_FILE) as f:
                self.total_rows = sum(1 for _ in f) - 1
            print(f"[PUPPY] CSV существует, строк: {self.total_rows}")

    # ── ORDERBOOK ─────────────────────────────────────────────
    async def on_orderbook(self, symbol: str, ob_type: str, data: dict):
        st = self.states.get(symbol)
        if not st: return
        if ob_type == "snapshot": st.book.apply_snapshot(data)
        else:                     st.book.apply_delta(data)

    # ── TRADES ────────────────────────────────────────────────
    async def on_trade(self, symbol: str, trade: dict):
        st = self.states.get(symbol)
        if not st: return
        sz = float(trade.get("v", 0))
        s  = trade.get("S", "")
        p  = float(trade.get("p", 0))
        if p > 0: st.last_price = p
        if s == "Buy":
            st.tick_buy_vol += sz
            st.velocity.add_tick(sz, 0.0)
        elif s == "Sell":
            st.tick_sell_vol += sz
            st.velocity.add_tick(0.0, sz)

        self._tick_count[symbol]   += 1
        self._tick_vol_sum[symbol] += sz

    # ── CANDLE ────────────────────────────────────────────────
    async def on_candle(self, symbol: str, cd: dict):
        st = self.states.get(symbol)
        if not st: return

        c = Candle(ts=cd["ts"],o=cd["o"],h=cd["h"],l=cd["l"],c=cd["c"],v=cd["v"])

        # ── BTC обновление ───────────────────────────────────
        if symbol == cfg.BTC_SYMBOL:
            st.on_candle(c, True)
            self.btc_price = c.c
            self._btc_prices.append(c.c)
            if st.ema_fast.ready:
                self.btc_ema5 = st.ema_fast.value
                ema15 = st.ema_mid.value if st.ema_mid.ready else self.btc_ema5
                up = self.btc_ema5 > ema15
                rising = self.btc_ema5 > self._btc_ema5_prev if self._btc_ema5_prev > 0 else True
                self._btc_ema5_prev = self.btc_ema5
                if up and rising:   self.btc_trend = "UP"
                elif up:            self.btc_trend = "WEAK"
                else:               self.btc_trend = "DOWN"
            return

        # ── Обновляем pending исходы ──────────────────────────
        self._update_outcomes(symbol, c)

        # ── Обновляем state ───────────────────────────────────
        st.on_candle(c, self.btc_trend == "UP")

        # Запоминаем цвет свечи для all_green/all_red
        self._last_green[symbol] = c.c > c.o

        tick_count   = self._tick_count.pop(symbol, 0)
        tick_vol_sum = self._tick_vol_sum.pop(symbol, 0.0)

        if not st.ready: return

        # ── Собираем признаки ─────────────────────────────────
        row = self._build_row(symbol, c, st, tick_count, tick_vol_sum)
        if row is None: return

        # Добавляем в pending (ждём исходов)
        pr = PendingRow(
            symbol=symbol,
            candle_id=st.candle_count,
            entry_price=c.c,
            data=row,
        )
        self._pending[symbol].append(pr)

        self.total_rows += 1
        elapsed = time.monotonic() - self.t0
        if cfg.LOG_TO_CONSOLE:
            print(f"[PUPPY] {symbol} свеча #{st.candle_count} "
                  f"δ={row['delta_ratio']:+.2f} ρ={row['density']:.2f} "
                  f"imb={row['imbalance_top5']:.2f}x vel={row['velocity']:.2f}x "
                  f"| строк:{self.total_rows} | {elapsed/3600:.1f}ч")

    def _update_outcomes(self, symbol: str, c: Candle):
        """Дозаполняем исходы для pending строк."""
        pending = self._pending[symbol]
        completed = []

        for pr in pending:
            pr.future.append((c.h, c.l, c.c))
            if len(pr.future) >= MAX_OUTCOME:
                completed.append(pr)

        for pr in completed:
            pending.remove(pr)
            self._finalize_row(pr)

    def _finalize_row(self, pr: PendingRow):
        """Записываем строку с исходами в CSV."""
        ep = pr.entry_price
        closes = [ep] + [f[2] for f in pr.future]
        highs  = [f[0] for f in pr.future]
        lows   = [f[1] for f in pr.future]

        d = pr.data
        for i, n in enumerate(cfg.OUTCOME_CANDLES):
            if n <= len(pr.future):
                d[f"ret_{n}c_pct"] = round((closes[n] - ep) / ep * 100, 4)
            else:
                d[f"ret_{n}c_pct"] = ""

        # Max up/down за 3 свечи
        h3 = highs[:3]; l3 = lows[:3]
        max_up   = (max(h3) - ep) / ep * 100 if h3 else 0
        max_down = (ep - min(l3)) / ep * 100  if l3 else 0
        d["max_up_3c_pct"]   = round(max_up,   4)
        d["max_down_3c_pct"] = round(max_down, 4)
        d["reached_025"] = int(max(max_up, max_down) >= cfg.OUTCOME_THRESHOLD_1)
        d["reached_050"] = int(max(max_up, max_down) >= cfg.OUTCOME_THRESHOLD_2)

        with open(cfg.CSV_FILE, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=HEADER)
            w.writerow(d)

    def _build_row(self, symbol, c: Candle, st: SymbolState,
                   tick_count: int, tick_vol_sum: float) -> Optional[dict]:
        try:
            rng  = c.h - c.l
            body = abs(c.c - c.o)

            body_ratio     = round(body / rng, 4)       if rng > 0 else 0
            wick_up        = c.h - max(c.o, c.c)
            wick_down      = min(c.o, c.c) - c.l
            wick_up_ratio  = round(wick_up   / rng, 4)  if rng > 0 else 0
            wick_down_ratio= round(wick_down / rng, 4)  if rng > 0 else 0
            is_green       = int(c.c > c.o)

            ef = st.ema_fast.value if st.ema_fast.ready else c.c
            em = st.ema_mid.value  if st.ema_mid.ready  else c.c
            close_vs_ema5  = round((c.c - ef) / ef * 100, 4) if ef > 0 else 0
            close_vs_ema15 = round((c.c - em) / em * 100, 4) if em > 0 else 0
            ema5_vs_ema15  = round((ef - em)  / em * 100, 4) if em > 0 else 0
            ema5_rising    = int(ef > st._pef) if hasattr(st, "_pef") and st._pef > 0 else 0

            rsi = st.rsi.update.__self__.avg_gain if hasattr(st.rsi, 'avg_gain') else 50
            # Получаем RSI из state (он уже считается в on_candle)
            rsi_val = 50.0
            if st.rsi.ready and st.rsi.avg_loss > 0:
                rsi_val = round(100 - 100/(1 + st.rsi.avg_gain/st.rsi.avg_loss), 2)

            # VWAP
            vwap = st.vwap._pv[-1]/st.vwap._vol[-1] if st.vwap._vol else c.c
            tp   = (c.h + c.l + c.c) / 3
            close_vs_vwap = round((c.c - vwap) / vwap * 100, 4) if vwap > 0 else 0

            # Volume trend
            vol_ratio = round(c.v / st.avg_vol, 3) if st.avg_vol > 0 else 1.0
            vol_trend = 0
            if len(st._vols) >= 3:
                vols = list(st._vols)
                if vols[-1] > vols[-2] > vols[-3]:  vol_trend = 1
                elif vols[-1] < vols[-2] < vols[-3]: vol_trend = -1

            # Delta
            total = c.bv + c.sv
            delta_ratio = round((c.bv - c.sv) / total, 4) if total > 0 else 0

            # Momentum
            momentum_3c = 0.0; momentum_accel = 0
            if len(st._closes) >= 4:
                closes = list(st._closes)
                p3 = closes[-4]; p_now = closes[-1]
                momentum_3c = round((p_now - p3) / p3 * 100, 4) if p3 > 0 else 0
                if len(st._closes) >= 7:
                    p6 = closes[-7]
                    prev_mom = (p3 - p6) / p6 * 100 if p6 > 0 else 0
                    momentum_accel = 1 if momentum_3c > prev_mom else (-1 if momentum_3c < prev_mom else 0)

            # Orderbook
            imb5  = 0.0; imb10 = 0.0; spread_pct = 0.0
            if st.book.ready:
                # топ-5
                top_bids5 = sorted(st.book.bids.keys(), reverse=True)[:5]
                top_asks5 = sorted(st.book.asks.keys())[:5]
                bv5 = sum(st.book.bids[p] for p in top_bids5)
                av5 = sum(st.book.asks[p] for p in top_asks5)
                imb5 = round(min(bv5/av5, 10.0), 3) if av5 > 0 else 2.0

                # топ-10
                top_bids10 = sorted(st.book.bids.keys(), reverse=True)[:10]
                top_asks10 = sorted(st.book.asks.keys())[:10]
                bv10 = sum(st.book.bids[p] for p in top_bids10)
                av10 = sum(st.book.asks[p] for p in top_asks10)
                imb10 = round(min(bv10/av10, 10.0), 3) if av10 > 0 else 2.0

                # spread
                best_bid = max(st.book.bids.keys()) if st.book.bids else 0
                best_ask = min(st.book.asks.keys()) if st.book.asks else 0
                mid = (best_bid + best_ask) / 2
                spread_pct = round((best_ask - best_bid) / mid * 100, 5) if mid > 0 else 0

            # Velocity
            velocity    = round(min(st.velocity.velocity, 50.0), 3)
            net_delta5s = round(st.velocity.current_net_delta(), 2)

            # Контекст
            green_count = sum(1 for v in self._last_green.values() if v)
            all_green   = int(green_count == len(cfg.SYMBOLS))
            all_red     = int(green_count == 0)

            # BTC distance
            btc_dist = 0.0
            if self.btc_ema5 > 0 and self.btc_price > 0:
                btc_dist = round((self.btc_price - self.btc_ema5) / self.btc_ema5 * 100, 4)

            avg_trade_size = round(tick_vol_sum / tick_count, 2) if tick_count > 0 else 0

            import datetime
            hour_utc = datetime.datetime.utcfromtimestamp(c.ts/1000).hour

            row = {
                "ts": c.ts, "symbol": symbol,
                "candle_id": st.candle_count,
                "hour_utc": hour_utc, "price": round(c.c, 6),
                "open": round(c.o,6), "high": round(c.h,6),
                "low": round(c.l,6),  "close": round(c.c,6),
                "volume": round(c.v, 2),
                "body_ratio": body_ratio,
                "wick_up_ratio": wick_up_ratio,
                "wick_down_ratio": wick_down_ratio,
                "is_green": is_green,
                "close_vs_ema5_pct":  close_vs_ema5,
                "close_vs_ema15_pct": close_vs_ema15,
                "ema5_vs_ema15_pct":  ema5_vs_ema15,
                "ema5_rising": ema5_rising,
                "rsi": rsi_val,
                "close_vs_vwap_pct": close_vs_vwap,
                "vol_ratio":   vol_ratio,
                "vol_trend_3c": vol_trend,
                "delta_ratio": delta_ratio,
                "buy_vol":  round(c.bv, 2),
                "sell_vol": round(c.sv, 2),
                "momentum_3c_pct": momentum_3c,
                "momentum_accel":  momentum_accel,
                "density": round(st.density, 4),
                "imbalance_top5":  imb5,
                "imbalance_top10": imb10,
                "spread_pct": spread_pct,
                "velocity":     velocity,
                "net_delta_5s": net_delta5s,
                "btc_trend":     self.btc_trend,
                "btc_ema5_dist_pct": btc_dist,
                "all_green":    all_green,
                "all_red":      all_red,
                "green_count":  green_count,
                "trade_count":  tick_count,
                "avg_trade_size": avg_trade_size,
                # Исходы заполняются в _finalize_row
                "ret_1c_pct": "", "ret_2c_pct": "",
                "ret_3c_pct": "", "ret_5c_pct": "",
                "max_up_3c_pct": "", "max_down_3c_pct": "",
                "reached_025": "", "reached_050": "",
            }
            return row
        except Exception as e:
            print(f"[PUPPY] Ошибка build_row {symbol}: {e}")
            return None

    def status(self) -> dict:
        elapsed = time.monotonic() - self.t0
        return {
            "rows":    self.total_rows,
            "hours":   round(elapsed/3600, 1),
            "pending": {s: len(q) for s, q in self._pending.items()},
            "btc":     self.btc_trend,
        }
