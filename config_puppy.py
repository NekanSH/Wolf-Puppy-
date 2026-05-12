"""Wolf Puppy — Scanner Config"""

SYMBOLS = ["ETHUSDT", "SOLUSDT", "XRPUSDT", "SUIUSDT"]
BTC_SYMBOL = "BTCUSDT"

KLINE_INTERVAL  = "5"
WARMUP_CANDLES  = 12

WS_URL           = "wss://stream.bybit.com/v5/public/linear"
WS_PING_SEC      = 20
WS_RECONNECT_SEC = 5

# Indicators (same as main bot)
EMA_FAST = 5; EMA_MID = 15; EMA_SLOW = 50
RSI_PERIOD = 14; VOLUME_AVG_PERIOD = 20; VWAP_PERIOD = 20
MOMENTUM_LOOKBACK = 5; HIGH_LOW_LOOKBACK = 20
DELTA_VOLUME_MIN_MULT = 1.0
BTC_TREND_WEIGHT = True
DENSITY_HISTORY = 5

# Orderbook
BOOK_DEPTH = 10   # пишем топ-10 для анализа
TICK_VEL_WINDOW = 5.0

# Outcomes: через сколько свечей фиксируем исход
OUTCOME_CANDLES = [1, 2, 3, 5]
OUTCOME_THRESHOLD_1 = 0.25   # % — наш порог trailing activate
OUTCOME_THRESHOLD_2 = 0.50   # % — сильное движение

CSV_FILE   = "puppy_data.csv"
LOG_TO_CONSOLE = True
WEB_PORT   = 8080
