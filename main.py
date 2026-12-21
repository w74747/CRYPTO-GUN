"""
MEXC Scalping Bot v5 — Ultra Rocket Edition
============================================
النسخة الأقوى: مصادر متعددة + كشف مبكر + مراقبة لحظية

الاستراتيجيات:
  S4 — Early Accum  : تراكم مبكر قبل الحركة (vol spike ×3 + RSI محايد) 🔮 تنبؤي
  S1 — RSI Bounce   : ارتداد من تشبع بيعي                              📉 تنبؤي
  S2 — Momentum     : زخم مع EMA وحجم                                  📈 شبه-تنبؤي
  S3 — Rocket       : ارتفاع مفاجئ +5%+ مع حجم ضخم                    🚀 رجعي

مصادر الإشارات (الجديدة):
  🏆 Top Gainers Scanner : أفضل 50 رابح كل 30 ث (بدلاً من فحص 3000!)
  🌊 Volume Anomaly      : عملات حجمها ارتفع >5× فجأة
  📈 New Listings        : تداول فوري على العملات المدرجة حديثاً
  🌐 CoinGecko Trending  : أكثر 7 عملات بحثاً كل 4 ساعات
  📚 Order Book Pressure : نسبة الشراء/البيع كمؤشر دخول

إدارة الصفقات:
  - TradeMonitor كل 5 ثواني (مراقبة لحظية)
  - Trailing Stop يتبع السعر بـ 8%
  - إغلاق جزئي: 30% عند +8%، 30% عند +15%، الباقي مع Trailing
  - Auto-Heal عند كل إعادة تشغيل
  - Retry لا نهائي للعمليات الحرجة
  - رأس مال ديناميكي: رصيد ÷ slots
"""

from __future__ import annotations
import asyncio, os, time, json as _json, logging, threading, random, datetime
from dataclasses import dataclass, field
from typing import Optional
import aiohttp, ccxt, pandas as pd, psycopg2, psycopg2.extras

logging.basicConfig(level=logging.INFO, format="%(message)s")

def _log(msg: str):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"{ts} | {msg}", flush=True)

# ══════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════
@dataclass
class Config:
    # ── API Keys ──
    mexc_api_key:       str   = field(default_factory=lambda: os.environ.get("MEXC_API_KEY", ""))
    mexc_api_secret:    str   = field(default_factory=lambda: os.environ.get("MEXC_API_SECRET", ""))
    telegram_token:     str   = field(default_factory=lambda: os.environ.get("TELEGRAM_BOT_TOKEN", ""))
    telegram_chat_id:   str   = field(default_factory=lambda: os.environ.get("TELEGRAM_CHAT_ID", ""))
    deepseek_api_key:   str   = field(default_factory=lambda: os.environ.get("DEEPSEEK_API_KEY", ""))
    database_url:       str   = field(default_factory=lambda: os.environ.get("DATABASE_URL", ""))
    fallback_db_url:    str   = field(default_factory=lambda: os.environ.get("FALLBACK_DATABASE_URL", ""))

    # ── رأس المال (ديناميكي: يفتح صفقات بحدود capital_per_trade من الرصيد الحر) ──
    capital:            float = field(default_factory=lambda: float(os.environ.get("TRADE_INVESTMENT_AMOUNT", "0")))
    capital_per_trade:  float = field(default_factory=lambda: float(os.environ.get("CAPITAL_PER_TRADE", "40")))
    max_slots:          int   = field(default_factory=lambda: int(os.environ.get("MAX_CONCURRENT_TRADES", "10")))  # حد أقصى للأمان فقط

    # ── توقيت ──
    scan_interval_min:  int   = field(default_factory=lambda: int(os.environ.get("SCAN_INTERVAL_MINUTES", "1")))
    monitor_interval:   int   = 5    # ثواني — مراقبة كل 5 ثواني
    reconcile_interval: int   = field(default_factory=lambda: int(os.environ.get("RECONCILE_INTERVAL_SECONDS", "180")))

    # ── فلاتر عامة ──
    min_volume_usd:     float = field(default_factory=lambda: float(os.environ.get("MIN_DAILY_VOLUME_USD", "50000")))
    market_spot:        bool  = True

    # ── S1: RSI Bounce ──
    s1_enabled:         bool  = field(default_factory=lambda: os.environ.get("S1_ENABLED", "true").lower() == "true")
    s1_rsi_oversold:    float = field(default_factory=lambda: float(os.environ.get("S1_RSI_OVERSOLD", "30")))
    s1_rsi_bounce:      float = field(default_factory=lambda: float(os.environ.get("S1_RSI_BOUNCE", "35")))
    s1_tp1_pct:         float = field(default_factory=lambda: float(os.environ.get("S1_TP1_PCT", "5.0")))
    s1_tp2_pct:         float = field(default_factory=lambda: float(os.environ.get("S1_TP2_PCT", "9.0")))
    s1_sl_pct:          float = field(default_factory=lambda: float(os.environ.get("S1_SL_PCT", "2.5")))

    # ── S2: Momentum ──
    s2_enabled:         bool  = field(default_factory=lambda: os.environ.get("S2_ENABLED", "true").lower() == "true")
    s2_rsi_min:         float = field(default_factory=lambda: float(os.environ.get("S2_RSI_MIN", "50")))
    s2_rsi_max:         float = field(default_factory=lambda: float(os.environ.get("S2_RSI_MAX", "65")))
    s2_vol_ratio:       float = field(default_factory=lambda: float(os.environ.get("S2_VOL_RATIO", "1.5")))
    s2_tp1_pct:         float = field(default_factory=lambda: float(os.environ.get("S2_TP1_PCT", "3.0")))
    s2_sl_pct:          float = field(default_factory=lambda: float(os.environ.get("S2_SL_PCT", "2.0")))

    # ── S3: Rocket Detector (الرئيسي) ──
    s3_enabled:         bool  = field(default_factory=lambda: os.environ.get("S3_ENABLED", "true").lower() == "true")
    s3_gain_1h_min:     float = field(default_factory=lambda: float(os.environ.get("S3_GAIN_1H_MIN", "3.0")))
    s3_gain_4h_min:     float = field(default_factory=lambda: float(os.environ.get("S3_GAIN_4H_MIN", "7.0")))
    s3_vol_spike:       float = field(default_factory=lambda: float(os.environ.get("S3_VOL_SPIKE", "2.0")))
    s3_rsi_max:         float = field(default_factory=lambda: float(os.environ.get("S3_RSI_MAX", "80")))
    s3_rsi_cap:         float = field(default_factory=lambda: float(os.environ.get("S3_RSI_CAP", "74")))
    s3_min_vol_ratio:   float = field(default_factory=lambda: float(os.environ.get("S3_MIN_VOL_RATIO", "1.0")))
    s3_fear_pause_max:  int   = field(default_factory=lambda: int(os.environ.get("S3_FEAR_PAUSE_MAX", "10")))  # 0 = تعطيل
    s3_partial1_pct:    float = field(default_factory=lambda: float(os.environ.get("S3_PARTIAL1_PCT", "8.0")))
    s3_partial2_pct:    float = field(default_factory=lambda: float(os.environ.get("S3_PARTIAL2_PCT", "15.0")))
    s3_partial1_ratio:  float = field(default_factory=lambda: float(os.environ.get("S3_PARTIAL1_RATIO", "0.30")))
    s3_partial2_ratio:  float = field(default_factory=lambda: float(os.environ.get("S3_PARTIAL2_RATIO", "0.30")))
    s3_trailing_pct:    float = field(default_factory=lambda: float(os.environ.get("S3_TRAILING_PCT", "8.0")))
    s3_sl_pct:          float = field(default_factory=lambda: float(os.environ.get("S3_SL_PCT", "4.0")))
    s3_min_vol_usd:     float = field(default_factory=lambda: float(os.environ.get("S3_MIN_VOL_USD", "30000")))

    # ── Trailing Stop عام ──
    trailing_trigger:   float = field(default_factory=lambda: float(os.environ.get("TRAILING_TRIGGER_PCT", "1.5")))
    trailing_pct:       float = field(default_factory=lambda: float(os.environ.get("TRAILING_PCT", "2.5")))

    # ── إعدادات مصادر الإشارات (الجديدة) ──
    # Top Gainers
    top_gainers_enabled: bool = field(default_factory=lambda: os.environ.get("TOP_GAINERS_ENABLED", "true").lower() == "true")
    top_gainers_count:   int  = field(default_factory=lambda: int(os.environ.get("TOP_GAINERS_COUNT", "50")))
    top_gainers_min_pct: float = field(default_factory=lambda: float(os.environ.get("TOP_GAINERS_MIN_PCT", "3.0")))

    # Volume Anomaly
    vol_anomaly_enabled: bool = field(default_factory=lambda: os.environ.get("VOL_ANOMALY_ENABLED", "true").lower() == "true")
    vol_anomaly_spike:   float = field(default_factory=lambda: float(os.environ.get("VOL_ANOMALY_SPIKE", "5.0")))

    # New Listings
    new_listings_enabled: bool = field(default_factory=lambda: os.environ.get("NEW_LISTINGS_ENABLED", "true").lower() == "true")
    new_listing_sl_pct:   float = field(default_factory=lambda: float(os.environ.get("NEW_LISTING_SL_PCT", "5.0")))
    new_listing_tp_pct:   float = field(default_factory=lambda: float(os.environ.get("NEW_LISTING_TP_PCT", "20.0")))

    # CoinGecko Trending
    coingecko_enabled:   bool = field(default_factory=lambda: os.environ.get("COINGECKO_ENABLED", "true").lower() == "true")
    coingecko_hours:     int  = field(default_factory=lambda: int(os.environ.get("COINGECKO_REFRESH_HOURS", "4")))

    # Order Book Pressure
    orderbook_enabled:   bool = field(default_factory=lambda: os.environ.get("ORDERBOOK_ENABLED", "true").lower() == "true")
    orderbook_ratio_min: float = field(default_factory=lambda: float(os.environ.get("ORDERBOOK_BUY_RATIO_MIN", "1.5")))

    # ── Binance Listing Monitor ──
    binance_listing_enabled: bool = field(default_factory=lambda: os.environ.get("BINANCE_LISTING_ENABLED", "true").lower() == "true")
    binance_listing_interval: int = field(default_factory=lambda: int(os.environ.get("BINANCE_LISTING_INTERVAL", "120")))  # ثانية

    # ── LunarCrush Social Signal ──
    lunarcrush_enabled:  bool = field(default_factory=lambda: os.environ.get("LUNARCRUSH_ENABLED", "false").lower() == "true")
    lunarcrush_api_key:  str  = field(default_factory=lambda: os.environ.get("LUNARCRUSH_API_KEY", ""))
    lunarcrush_min_score: float = field(default_factory=lambda: float(os.environ.get("LUNARCRUSH_MIN_SCORE", "50")))

    # ── Funding Rate (MEXC Futures) ──
    funding_rate_enabled: bool = field(default_factory=lambda: os.environ.get("FUNDING_RATE_ENABLED", "true").lower() == "true")
    funding_rate_threshold: float = field(default_factory=lambda: float(os.environ.get("FUNDING_RATE_THRESHOLD", "-0.001")))  # -0.1% = squeeze قادم

    # ── CryptoPanic News Filter ──
    cryptopanic_enabled: bool = field(default_factory=lambda: os.environ.get("CRYPTOPANIC_ENABLED", "false").lower() == "true")
    cryptopanic_api_key: str  = field(default_factory=lambda: os.environ.get("CRYPTOPANIC_API_KEY", ""))
    cryptopanic_block_negative: bool = True  # يمنع الدخول عند أخبار سلبية
    cryptopanic_bullish_signal: bool = field(default_factory=lambda: os.environ.get("CRYPTOPANIC_BULLISH", "true").lower() == "true")  # خبر إيجابي = إشارة شراء


    # ── CoinGecko Gainers (تحسين) ──
    coingecko_gainers_enabled: bool = field(default_factory=lambda: os.environ.get("COINGECKO_GAINERS_ENABLED", "true").lower() == "true")
    coingecko_gainers_hours:   float = field(default_factory=lambda: float(os.environ.get("COINGECKO_GAINERS_HOURS", "1.0")))  # تحديث كل ساعة

    # ── Small Cap Volume Spike — اكتشاف العملات الصغيرة المبكر ──
    small_cap_enabled:    bool  = field(default_factory=lambda: os.environ.get("SMALL_CAP_ENABLED", "true").lower() == "true")
    small_cap_max_vol:    float = field(default_factory=lambda: float(os.environ.get("SMALL_CAP_MAX_VOL_USD", "2000000")))   # حجم يومي أقصى $2M
    small_cap_min_vol:    float = field(default_factory=lambda: float(os.environ.get("SMALL_CAP_MIN_VOL_USD", "30000")))    # حجم يومي أدنى $30K
    small_cap_spike:      float = field(default_factory=lambda: float(os.environ.get("SMALL_CAP_SPIKE", "3.0")))            # ارتفاع الحجم ×3
    small_cap_min_gain:   float = field(default_factory=lambda: float(os.environ.get("SMALL_CAP_MIN_GAIN", "1.5")))         # ارتفاع سعري ≥ 1.5%
    small_cap_max_gain:   float = field(default_factory=lambda: float(os.environ.get("SMALL_CAP_MAX_GAIN", "10.0")))        # ارتفاع سعري ≤ 10% (لم يتشبع بعد)
    small_cap_count:      int   = field(default_factory=lambda: int(os.environ.get("SMALL_CAP_COUNT", "30")))

    # ── قائمة سوداء ──
    blacklisted_assets: set = field(default_factory=lambda: {
        "AAVE","COMP","MKR","CRV","LDO","UNI","SUSHI","BAL","CAKE","YFI",
        "SNX","DYDX","FUN","WIN","DICE","BET","RLB","NSFW","ADULTS",
        "MANA","SAND","GALA","AXS","SLP","XMR","DASH","ZEC",
        "BULL","BEAR","3L","3S","UP","DOWN",
        # عملات ذات تقلب عالٍ وخسائر متكررة — محظورة
        "PNIC","GROK","MONTRA",
    })
    shariah_filter:     bool  = field(default_factory=lambda: os.environ.get("SHARIAH_FILTER_ENABLED", "false").lower() == "true")

    # ── Fear & Greed ──
    fear_greed_enabled:  bool  = field(default_factory=lambda: os.environ.get("FEAR_GREED_ENABLED", "true").lower() == "true")
    fear_greed_freeze:   int   = field(default_factory=lambda: int(os.environ.get("FEAR_GREED_FREEZE_ABOVE", "85")))  # تجميد إذا > 85

    # ── BTC Trend Filter ──
    btc_filter_enabled:  bool  = field(default_factory=lambda: os.environ.get("BTC_FILTER_ENABLED", "true").lower() == "true")
    btc_crash_threshold: float = field(default_factory=lambda: float(os.environ.get("BTC_CRASH_THRESHOLD", "-3.0")))  # %

    # ── Open Interest ──
    oi_enabled:          bool  = field(default_factory=lambda: os.environ.get("OI_ENABLED", "true").lower() == "true")

    # ── EMA Cross ──
    ema_cross_enabled:   bool  = field(default_factory=lambda: os.environ.get("EMA_CROSS_ENABLED", "true").lower() == "true")
    ema_fast:            int   = field(default_factory=lambda: int(os.environ.get("EMA_FAST", "9")))
    ema_slow:            int   = field(default_factory=lambda: int(os.environ.get("EMA_SLOW", "21")))

    # ── S4: Early Accumulation (تنبؤي) ──
    s4_enabled:          bool  = field(default_factory=lambda: os.environ.get("S4_ENABLED", "true").lower() == "true")
    s4_vol_spike_15m:    float = field(default_factory=lambda: float(os.environ.get("S4_VOL_SPIKE_15M", "3.0")))   # حجم × 3 في 15min
    s4_rsi_min:          float = field(default_factory=lambda: float(os.environ.get("S4_RSI_MIN", "35")))           # RSI صاعد من 35+
    s4_rsi_max:          float = field(default_factory=lambda: float(os.environ.get("S4_RSI_MAX", "55")))           # لم يتشبع بعد
    s4_price_stable_pct: float = field(default_factory=lambda: float(os.environ.get("S4_PRICE_STABLE_PCT", "2.0"))) # السعر لم يرتفع أكثر من 2% (قبل الحركة)
    s4_min_vol_usd:      float = field(default_factory=lambda: float(os.environ.get("S4_MIN_VOL_USD", "50000")))
    s4_tp1_pct:          float = field(default_factory=lambda: float(os.environ.get("S4_TP1_PCT", "4.0")))
    s4_sl_pct:           float = field(default_factory=lambda: float(os.environ.get("S4_SL_PCT", "2.5")))

    # ── AI ──
    ai_enabled:         bool  = field(default_factory=lambda: os.environ.get("AI_COMMITTEE_ENABLED", "true").lower() == "true")
    deepseek_model:     str   = "deepseek-v4-flash"
    smart_report_hours: int   = field(default_factory=lambda: int(os.environ.get("SMART_REPORT_INTERVAL_HOURS", "2")))


# ══════════════════════════════════════════════════════════════
# DATABASE
# ══════════════════════════════════════════════════════════════
class TradeDB:
    """PostgreSQL — Primary + Fallback"""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS trades (
        id              SERIAL PRIMARY KEY,
        symbol          TEXT NOT NULL,
        strategy        TEXT NOT NULL DEFAULT 'S1',
        signal_source   TEXT DEFAULT 'scan',
        opened_at       TIMESTAMPTZ DEFAULT NOW(),
        closed_at       TIMESTAMPTZ,
        entry_price     DOUBLE PRECISION,
        exit_price      DOUBLE PRECISION,
        filled_qty      DOUBLE PRECISION,
        exit_qty        DOUBLE PRECISION,
        capital_usd     DOUBLE PRECISION,
        sl_price        DOUBLE PRECISION,
        tp1_price       DOUBLE PRECISION,
        tp2_price       DOUBLE PRECISION,
        tp3_price       DOUBLE PRECISION,
        tp1_order_id    TEXT,
        sl_order_id     TEXT,
        is_futures      BOOLEAN DEFAULT FALSE,
        exit_type       TEXT,
        net_pnl_usd     DOUBLE PRECISION,
        net_pnl_pct     DOUBLE PRECISION,
        ai_verdict      TEXT,
        notes           TEXT,
        partial1_done   BOOLEAN DEFAULT FALSE,
        partial2_done   BOOLEAN DEFAULT FALSE,
        remaining_qty   DOUBLE PRECISION DEFAULT 0
    );
    ALTER TABLE trades ADD COLUMN IF NOT EXISTS partial1_done BOOLEAN DEFAULT FALSE;
    ALTER TABLE trades ADD COLUMN IF NOT EXISTS partial2_done BOOLEAN DEFAULT FALSE;
    ALTER TABLE trades ADD COLUMN IF NOT EXISTS realized_usd DOUBLE PRECISION DEFAULT 0;
    CREATE TABLE IF NOT EXISTS shadow_signals (
        id SERIAL PRIMARY KEY,
        created_at TIMESTAMPTZ DEFAULT NOW(),
        symbol TEXT, strategy TEXT, reason TEXT,
        price0 DOUBLE PRECISION, p1h DOUBLE PRECISION, p4h DOUBLE PRECISION
    );
    ALTER TABLE trades ADD COLUMN IF NOT EXISTS remaining_qty DOUBLE PRECISION DEFAULT 0;
    CREATE TABLE IF NOT EXISTS missed_movers (
        symbol TEXT, day DATE,
        first_seen TIMESTAMPTZ DEFAULT NOW(),
        first_pct DOUBLE PRECISION, first_price DOUBLE PRECISION,
        max_pct DOUBLE PRECISION, max_price DOUBLE PRECISION, max_at TIMESTAMPTZ,
        vol DOUBLE PRECISION,
        PRIMARY KEY (symbol, day)
    );
    CREATE TABLE IF NOT EXISTS bot_cache (
        key     TEXT PRIMARY KEY,
        value   TEXT,
        updated TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_trades_open ON trades(closed_at) WHERE closed_at IS NULL;
    CREATE TABLE IF NOT EXISTS watchlist (
        symbol      TEXT PRIMARY KEY,
        added_at    TIMESTAMPTZ DEFAULT NOW(),
        score       INT DEFAULT 0,
        last_check  TIMESTAMPTZ,
        note        TEXT
    );
    CREATE TABLE IF NOT EXISTS market_daily_top (
        id              SERIAL PRIMARY KEY,
        report_date     DATE NOT NULL,
        rank            INT NOT NULL,
        symbol          TEXT NOT NULL,
        price           DOUBLE PRECISION,
        change_pct_24h  DOUBLE PRECISION,
        volume_usd_24h  DOUBLE PRECISION,
        high_24h        DOUBLE PRECISION,
        low_24h         DOUBLE PRECISION,
        market_cap_usd  DOUBLE PRECISION,
        created_at      TIMESTAMPTZ DEFAULT NOW(),
        UNIQUE(report_date, symbol)
    );
    CREATE TABLE IF NOT EXISTS bot_seen_opportunities (
        id              SERIAL PRIMARY KEY,
        seen_at         TIMESTAMPTZ DEFAULT NOW(),
        symbol          TEXT NOT NULL,
        strategy        TEXT,
        signal_source   TEXT,
        score           INT DEFAULT 0,
        rsi_15m         DOUBLE PRECISION,
        rsi_1h          DOUBLE PRECISION,
        vol_ratio       DOUBLE PRECISION,
        price_at_signal DOUBLE PRECISION,
        was_traded      BOOLEAN DEFAULT FALSE,
        skip_reason     TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_market_top_date ON market_daily_top(report_date);
    CREATE INDEX IF NOT EXISTS idx_bot_opps_date ON bot_seen_opportunities(seen_at);
    """

    def __init__(self, primary_url: str, fallback_url: str = ""):
        self._primary  = primary_url
        self._fallback = fallback_url
        self._conn     = None
        self._lock     = threading.Lock()
        self._init_db()

    def _init_db(self):
        for label, url in [("Primary", self._primary), ("Fallback", self._fallback)]:
            if not url:
                continue
            try:
                conn = psycopg2.connect(url, connect_timeout=10)
                conn.autocommit = True
                with conn.cursor() as c:
                    for stmt in self.SCHEMA.split(";"):
                        if stmt.strip():
                            c.execute(stmt)
                self._conn = conn
                _log(f"[DB] ✅ {label} متصل")
                return
            except Exception as e:
                _log(f"[DB] ⚠️ {label}: {e}")

    def _get_conn(self):
        try:
            if self._conn:
                self._conn.cursor().execute("SELECT 1")
                return self._conn
        except Exception:
            pass
        self._init_db()
        return self._conn

    def execute(self, sql: str, params=None, fetch=False):
        with self._lock:
            conn = self._get_conn()
            if not conn:
                return None
            try:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as c:
                    c.execute(sql, params or ())
                    if fetch:
                        return c.fetchall()
                    return True
            except Exception as e:
                _log(f"[DB] ❌ {e}")
                return None

    def upsert_trade(self, symbol: str, strategy: str, entry_price: float,
                     filled_qty: float, capital: float, sl: float,
                     tp1: float, tp2: float, tp3: float,
                     is_futures: bool = False, ai_verdict: str = "",
                     tp1_order_id: str = "", sl_order_id: str = "",
                     signal_source: str = "scan") -> Optional[int]:
        # تحويل صريح لـ float لمنع np.float64 من كسر PostgreSQL
        entry_price = float(entry_price)
        filled_qty  = float(filled_qty)
        capital     = float(capital)
        sl          = float(sl)
        tp1         = float(tp1)
        tp2         = float(tp2)
        tp3         = float(tp3)
        with self._lock:
            conn = self._get_conn()
            if not conn:
                return None
            try:
                with conn.cursor() as c:
                    c.execute(
                        """INSERT INTO trades
                           (symbol,strategy,signal_source,entry_price,filled_qty,capital_usd,
                            sl_price,tp1_price,tp2_price,tp3_price,is_futures,
                            ai_verdict,tp1_order_id,sl_order_id)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                        (symbol, strategy, signal_source, entry_price, filled_qty, capital,
                         sl, tp1, tp2, tp3, is_futures, ai_verdict,
                         tp1_order_id, sl_order_id),
                    )
                    r = c.fetchone()
                    trade_id = r[0] if r else None
                    if trade_id:
                        _log(f"[DB] ✅ تسجيل صفقة #{trade_id}: {symbol} @ {entry_price}")
                    return trade_id
            except Exception as e:
                _log(f"[DB] ❌ upsert_trade {symbol}: {e}")
                try:
                    if not conn.autocommit:
                        conn.rollback()
                except Exception:
                    pass
                return None

    def close_trade(self, trade_id: int, exit_price: float, exit_qty: float,
                    exit_type: str, net_pnl_usd: float, net_pnl_pct: float):
        self.execute(
            """UPDATE trades SET closed_at=NOW(), exit_price=%s, exit_qty=%s,
               exit_type=%s, net_pnl_usd=%s + COALESCE(realized_usd,0), net_pnl_pct=%s
               WHERE id=%s""",
            (exit_price, exit_qty, exit_type, net_pnl_usd, net_pnl_pct, trade_id),
        )

    def update_sl(self, trade_id: int, new_sl: float):
        self.execute("UPDATE trades SET sl_price=%s WHERE id=%s", (float(new_sl), trade_id))

    def update_tp1_order_id(self, trade_id: int, tp1_order_id: str):
        self.execute("UPDATE trades SET tp1_order_id=%s WHERE id=%s", (tp1_order_id, trade_id))

    def update_targets(self, trade_id: int, sl_price: float, tp1_price: float):
        """تحديث أهداف SL/TP1 للصفقة (مراجعة AutoHeal)"""
        self.execute(
            "UPDATE trades SET sl_price=GREATEST(COALESCE(sl_price,0), %s), tp1_price=%s WHERE id=%s",
            (float(sl_price), float(tp1_price), trade_id)
        )

    def update_partial1(self, trade_id: int, remaining_qty: float, new_sl: float,
                        realized_usd: float = 0.0):
        """يُسجّل تحقيق TP1 الجزئي في DB (مع الربح المحقق) — يمنع تكرار الإشعار بعد إعادة التشغيل"""
        self.execute(
            "UPDATE trades SET partial1_done=TRUE, remaining_qty=%s, sl_price=%s, "
            "realized_usd=COALESCE(realized_usd,0)+%s WHERE id=%s",
            (float(remaining_qty), float(new_sl), float(realized_usd), trade_id)
        )

    def update_partial2(self, trade_id: int, remaining_qty: float, new_sl: float,
                        realized_usd: float = 0.0):
        """يُسجّل تحقيق TP2 الجزئي في DB (مع الربح المحقق)"""
        self.execute(
            "UPDATE trades SET partial2_done=TRUE, remaining_qty=%s, sl_price=%s, "
            "realized_usd=COALESCE(realized_usd,0)+%s WHERE id=%s",
            (float(remaining_qty), float(new_sl), float(realized_usd), trade_id)
        )

    # ── Watchlist ──
    def watchlist_add(self, symbol: str, score: int = 0, note: str = ""):
        self.execute(
            """INSERT INTO watchlist (symbol, score, note, added_at)
               VALUES (%s, %s, %s, NOW())
               ON CONFLICT (symbol) DO UPDATE
               SET score=EXCLUDED.score, note=EXCLUDED.note, added_at=NOW()""",
            (symbol, score, note)
        )

    def watchlist_remove(self, symbol: str):
        self.execute("DELETE FROM watchlist WHERE symbol=%s", (symbol,))

    def watchlist_all(self) -> list:
        rows = self.execute(
            "SELECT symbol, added_at, score, last_check, note FROM watchlist ORDER BY added_at",
            fetch=True
        )
        return list(rows) if rows else []

    def watchlist_update_check(self, symbol: str):
        self.execute(
            "UPDATE watchlist SET last_check=NOW() WHERE symbol=%s", (symbol,)
        )

    def watchlist_cleanup(self):
        """حذف العملات التي مضى عليها أكثر من 24 ساعة"""
        self.execute(
            "DELETE FROM watchlist WHERE added_at < NOW() - INTERVAL '24 hours'"
        )

    # ── Market Daily Top ──
    def save_daily_top(self, report_date: str, coins: list):
        """يحفظ أفضل 20 عملة ليوم معين"""
        for rank, coin in enumerate(coins[:20], 1):
            self.execute(
                """INSERT INTO market_daily_top
                   (report_date, rank, symbol, price, change_pct_24h, volume_usd_24h,
                    high_24h, low_24h)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (report_date, symbol) DO UPDATE
                   SET rank=EXCLUDED.rank, price=EXCLUDED.price,
                       change_pct_24h=EXCLUDED.change_pct_24h,
                       volume_usd_24h=EXCLUDED.volume_usd_24h""",
                (report_date, rank, coin.get("symbol", ""),
                 coin.get("price", 0), coin.get("change_pct", 0),
                 coin.get("volume", 0), coin.get("high", 0), coin.get("low", 0))
            )

    def get_daily_top(self, report_date: str) -> list:
        rows = self.execute(
            "SELECT rank, symbol, change_pct_24h, volume_usd_24h, price FROM market_daily_top "
            "WHERE report_date=%s ORDER BY rank",
            (report_date,), fetch=True
        )
        return list(rows) if rows else []

    # ── Bot Opportunities ──
    def save_opportunity(self, symbol: str, strategy: str, signal_source: str,
                         score: int, rsi_15m: float, rsi_1h: float,
                         vol_ratio: float, price: float,
                         was_traded: bool = False, skip_reason: str = ""):
        self.execute(
            """INSERT INTO bot_seen_opportunities
               (symbol, strategy, signal_source, score, rsi_15m, rsi_1h,
                vol_ratio, price_at_signal, was_traded, skip_reason)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (symbol, strategy, signal_source, score, rsi_15m, rsi_1h,
             vol_ratio, price, was_traded, skip_reason)
        )

    def get_opportunities_today(self) -> list:
        rows = self.execute(
            """SELECT symbol, strategy, signal_source, score, was_traded, skip_reason,
                      price_at_signal, seen_at
               FROM bot_seen_opportunities
               WHERE seen_at >= NOW() - INTERVAL '24 hours'
               ORDER BY seen_at DESC""",
            fetch=True
        )
        return list(rows) if rows else []

    def compare_market_vs_bot(self, report_date: str) -> dict:
        """مقارنة: كم من أفضل 20 عملة في السوق رآها البوت فرصة؟"""
        top20 = self.get_daily_top(report_date)
        # يتعامل مع dict أو tuple
        def _sym_top(r):
            if isinstance(r, dict):
                return r.get("symbol", "").replace("USDT", "").replace("/", "")
            return r[1].replace("USDT", "").replace("/", "")
        top20_symbols = {_sym_top(r) for r in top20}

        opps = self.get_opportunities_today()
        def _sym_opp(r):
            sym = r["symbol"] if isinstance(r, dict) else r[0]
            return sym.replace("/USDT", "")
        def _traded(r):
            return r["was_traded"] if isinstance(r, dict) else r[4]
        bot_symbols = {_sym_opp(r) for r in opps}
        traded = {_sym_opp(r) for r in opps if _traded(r)}  # was_traded

        overlap = top20_symbols & bot_symbols
        traded_overlap = top20_symbols & traded

        return {
            "top20": list(top20_symbols),
            "bot_seen": len(bot_symbols),
            "overlap": list(overlap),
            "traded_overlap": list(traded_overlap),
            "coverage_pct": round(len(overlap) / max(len(top20_symbols), 1) * 100, 1)
        }

    def get_open_trades(self) -> list:
        rows = self.execute(
            "SELECT * FROM trades WHERE closed_at IS NULL ORDER BY opened_at",
            fetch=True,
        )
        return list(rows) if rows else []

    def get_monthly_summary(self) -> dict:
        rows = self.execute(
            """SELECT COUNT(*) total,
                      SUM(CASE WHEN net_pnl_usd>0 THEN 1 ELSE 0 END) wins,
                      COALESCE(SUM(net_pnl_usd),0) pnl
               FROM trades
               WHERE closed_at IS NOT NULL
                 AND date_trunc('month',opened_at)=date_trunc('month',NOW())""",
            fetch=True,
        )
        if rows:
            r = dict(rows[0])
            total = r.get("total") or 0
            wins  = r.get("wins")  or 0
            return {
                "total": total, "wins": wins,
                "pnl":   float(r.get("pnl") or 0),
                "winrate": round(wins / total * 100, 1) if total else 0,
            }
        return {"total": 0, "wins": 0, "pnl": 0.0, "winrate": 0}

    def cache_set(self, key: str, value: str):
        self.execute(
            "INSERT INTO bot_cache(key,value,updated) VALUES(%s,%s,NOW()) "
            "ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated=NOW()",
            (key, value),
        )

    def cache_get(self, key: str) -> Optional[str]:
        rows = self.execute("SELECT value FROM bot_cache WHERE key=%s", (key,), fetch=True)
        if rows:
            return dict(rows[0]).get("value")
        return None


# ══════════════════════════════════════════════════════════════
# SLOT MANAGER
# ══════════════════════════════════════════════════════════════
@dataclass
class SlotState:
    symbol:        str
    strategy:      str           = "S1"
    signal_source: str           = "scan"
    entry_price:   float         = 0.0
    filled_qty:    float         = 0.0
    capital:       float         = 0.0
    sl_price:      float         = 0.0
    tp1_price:     float         = 0.0
    tp2_price:     float         = 0.0
    tp3_price:     float         = 0.0
    tp1_order_id:  str           = ""
    sl_order_id:   str           = ""
    is_futures:    bool          = False
    db_trade_id:   Optional[int] = None
    opened_at:     float         = field(default_factory=time.time)
    highest_price: float         = 0.0
    trailing_sl:   float         = 0.0
    partial1_done: bool          = False
    partial2_done: bool          = False
    realized_usd:  float         = 0.0   # ربح محقق من البيع الجزئي (TP1/TP2)
    remaining_qty: float         = 0.0
    atr_pct:            float         = 0.0   # ATR% عند فتح الصفقة (للـ trailing)
    last_target_review: float         = 0.0   # آخر وقت مراجعة الأهداف (unix timestamp)


class SlotManager:
    def __init__(self, max_slots: int, capital_per_trade: float = 40.0):
        self._slots: dict[str, SlotState] = {}
        self._max   = max_slots          # حد أقصى مطلق للأمان
        self._cap   = capital_per_trade  # حجم كل صفقة بالـ USDT
        self._free_usdt_fn = None        # دالة تُعيد الرصيد الحر (تُضبط من Orchestrator)
        self._lock  = threading.Lock()

    @property
    def used(self) -> int:
        return len(self._slots)

    @property
    def free(self) -> int:
        """عدد الـ slots المتاحة (حد أقصى فقط — الرصيد يُفحص في scan_loop)"""
        return max(0, self._max - self.used)

    def can_open(self, symbol: str, free_usdt: float) -> bool:
        """هل يمكن فتح صفقة جديدة؟ يستقبل الرصيد الحر مباشرة بدون API call.
        استخدم symbol='__check__' للفحص العام بدون تحقق من الرمز."""
        with self._lock:
            if symbol != "__check__" and symbol in self._slots:
                return False
            if self.used >= self._max:
                return False
            return free_usdt >= self._cap * 0.8

    def is_vacant(self, symbol: str) -> bool:
        """فحص بسيط بدون API — يُستخدم للتحقق السريع فقط"""
        with self._lock:
            return symbol not in self._slots and self.used < self._max

    def occupy(self, state: SlotState):
        with self._lock:
            self._slots[state.symbol] = state

    def release(self, symbol: str):
        with self._lock:
            self._slots.pop(symbol, None)

    def get(self, symbol: str) -> Optional[SlotState]:
        return self._slots.get(symbol)

    def all(self) -> list[SlotState]:
        return list(self._slots.values())

    def all_symbols(self) -> list[str]:
        return list(self._slots.keys())

    def update(self, symbol: str, **kw):
        s = self._slots.get(symbol)
        if s:
            for k, v in kw.items():
                # الوقف لا ينزل أبداً على صفقة قائمة (SL_MONOTONIC=0 للتعطيل)
                if k in ("sl_price", "trailing_sl") and os.environ.get("SL_MONOTONIC", "1") == "1":
                    try:
                        cur = float(getattr(s, k, 0) or 0)
                        if cur > 0 and float(v) < cur:
                            continue
                    except Exception:
                        pass
                setattr(s, k, v)


# ══════════════════════════════════════════════════════════════
# EXECUTOR — MEXC
# ══════════════════════════════════════════════════════════════
class Executor:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.exchange: ccxt.mexc = self._connect()
        self._geo_blocked: set = set()  # عملات محجوبة جغرافياً (11444)
        self._tickers_cache: dict = {}  # آخر fetch_tickers

    def _connect(self) -> ccxt.mexc:
        ex = ccxt.mexc({
            "apiKey":    self.cfg.mexc_api_key,
            "secret":    self.cfg.mexc_api_secret,
            "options":   {"defaultType": "spot"},
            "enableRateLimit": True,
        })
        markets = ex.load_markets()
        _log(f"[Executor] ✅ Spot متصل — {len(markets)} زوج")
        return ex

    def live_price(self, symbol: str) -> float:
        try:
            t = self.exchange.fetch_ticker(symbol)
            return float(t.get("last") or t.get("close") or 0)
        except Exception:
            return 0.0

    def free_usdt(self) -> float:
        try:
            bal = self.exchange.fetch_balance({"type": "spot"})
            return float(bal.get("USDT", {}).get("free", 0) or
                         bal.get("free", {}).get("USDT", 0))
        except Exception:
            return 0.0

    def market_buy(self, symbol: str, capital: float) -> Optional[dict]:
        try:
            price = self.live_price(symbol)
            if price <= 0:
                return None
            try:
                cap = float(self.exchange.cost_to_precision(symbol, capital))
            except Exception:
                cap = capital
            order = self.exchange.create_market_buy_order(
                symbol, cap, {"quoteOrderQty": cap}
            )
            filled_price = float(order.get("average") or order.get("price") or price)
            filled_qty   = float(order.get("filled") or cap / filled_price)
            _log(f"[Executor] ✅ BUY {symbol} qty={filled_qty:.6f} @ {filled_price:.6g}")
            return {"price": filled_price, "qty": filled_qty, "order": order}
        except ccxt.InsufficientFunds as e:
            _log(f"[Executor] ❌ رصيد غير كافٍ {symbol}: {e}")
        except Exception as e:
            err = str(e)
            _log(f"[Executor] ❌ market_buy {symbol}: {e}")
            # 11444 = قيود جغرافية / 70015 = لا يمكن التداول / 10007 = لا يدعم API
            if "11444" in err or "70015" in err or "10007" in err:
                base = symbol.replace("/USDT", "")
                self._geo_blocked.add(base)
                _log(f"[Executor] ⛔ {symbol} غير متاح — أُضيف للـ blacklist")
        return None

    def place_limit_sell(self, symbol: str, qty: float, price: float) -> Optional[str]:
        try:
            # ── TP1 يبيع نسبة من الكمية فقط (TP1_SELL_RATIO، افتراضي 50%) والباقي يتابع TP2/Trailing ──
            qty = qty * min(1.0, max(0.1, float(os.environ.get("TP1_SELL_RATIO", "0.5"))))
            # ── فحص الحد الأدنى لـ MEXC: 2 USDT ──
            if price > 0 and qty * price < 2.0:
                _log(f"[Executor] place_limit_sell {symbol}: قيمة ${qty*price:.4f} < $2 — تخطي (أقل من الحد)")
                return None

            # تقريب الكمية لدقة MEXC
            prec_qty = float(self.exchange.amount_to_precision(symbol, qty * 0.999))
            if prec_qty <= 0:
                _log(f"[Executor] place_limit_sell {symbol}: prec_qty=0, skip")
                return None
            if prec_qty * price < 2.0:
                _log(f"[Executor] place_limit_sell {symbol}: بعد التقريب ${prec_qty*price:.4f} < $2 — تخطي")
                return None

            try:
                order = self.exchange.create_limit_sell_order(symbol, prec_qty, price)
                oid = str(order.get("id", ""))
                _log(f"[Executor] ✅ TP1 order placed {symbol} qty={prec_qty} @ {price:.6g} val=${prec_qty*price:.2f} id={oid}")
                return oid
            except Exception as e1:
                err = str(e1)
                # 30005 = Oversold — جرّب الرصيد الفعلي
                if "30005" in err or "oversold" in err.lower():
                    _log(f"[Executor] {symbol} Oversold — جلب الرصيد الفعلي")
                    try:
                        base = symbol.replace("/USDT", "")
                        bal = self.exchange.fetch_balance({"type": "spot"})
                        actual_total = float(bal.get(base, {}).get("free", 0) or 0) + \
                                       float(bal.get(base, {}).get("used", 0) or 0)
                        if actual_total * price >= 2.0:
                            safe_qty = float(self.exchange.amount_to_precision(symbol, actual_total * 0.995))
                            order2 = self.exchange.create_limit_sell_order(symbol, safe_qty, price)
                            oid2 = str(order2.get("id", ""))
                            _log(f"[Executor] ✅ TP1 retry {symbol} qty={safe_qty} @ {price:.6g} val=${safe_qty*price:.2f} id={oid2}")
                            return oid2
                    except Exception as e2:
                        _log(f"[Executor] TP1 retry {symbol}: {e2}")
                raise e1
        except Exception as e:
            _log(f"[Executor] place_limit_sell {symbol}: {e}")
            return None

    def market_sell(self, symbol: str, qty: float):
        """
        Returns:
          True   — بيع ناجح
          "dust" — قيمة أقل من $1 (30002)، لا يمكن بيعها → تُعامَل كغبار
          False  — فشل عام
        """
        for attempt in range(1, 4):  # 3 محاولات فقط
            try:
                prec = float(self.exchange.amount_to_precision(symbol, qty))
                if prec <= 0:
                    return "dust"
                self.exchange.create_market_sell_order(symbol, prec)
                _log(f"[Executor] ✅ SELL {symbol} qty={prec:.6f}")
                return True
            except ccxt.InsufficientFunds:
                try:
                    bal = self.exchange.fetch_balance({"type": "spot"})
                    base = symbol.replace("/USDT", "")
                    actual = float(bal.get(base, {}).get("free", 0))
                    if actual > 0:
                        qty = actual * 0.999
                        continue
                except Exception:
                    pass
                return False
            except Exception as e:
                err = str(e)
                # 30002 = أقل من الحد الأدنى ($1) — غبار لا يمكن بيعه
                if "30002" in err or "minimum" in err.lower():
                    _log(f"[Executor] ⚠️ {symbol} أقل من الحد الأدنى — غبار")
                    return "dust"
                _log(f"[Executor] market_sell {symbol} attempt {attempt}: {e}")
                time.sleep(2)
        return False

    def fetch_coin_balance_usdt(self, symbol: str, price: float) -> float:
        """يجلب القيمة الفعلية للعملة على البورصة بالدولار (free + used)"""
        try:
            base = symbol.replace("/USDT", "")
            bal = self.exchange.fetch_balance({"type": "spot"})
            free = float(bal.get(base, {}).get("free", 0))
            used = float(bal.get(base, {}).get("used", 0))
            qty  = free + used  # used = محجوز في أوردرات TP مفتوحة
            return qty * price
        except Exception:
            return -1  # -1 = فشل الجلب، لا نعامله كغبار

    def cancel_order(self, symbol: str, order_id: str):
        try:
            self.exchange.cancel_order(order_id, symbol)
        except Exception:
            pass

    def cancel_all_sells(self, symbol: str) -> int:
        """يلغي كل أوردرات البيع المفتوحة للرمز لتحرير الكمية المحجوزة قبل البيع بالسوق"""
        n = 0
        try:
            for o in (self.exchange.fetch_open_orders(symbol) or []):
                if o.get("side") == "sell":
                    try:
                        self.exchange.cancel_order(str(o.get("id")), symbol)
                        n += 1
                    except Exception as ce:
                        _log(f"[Executor] cancel sell {symbol}: {ce}")
            if n:
                _log(f"[Executor] 🧹 ألغيت {n} أوردر بيع مفتوح لـ {symbol} لتحرير الكمية")
                time.sleep(0.5)
        except Exception as e:
            _log(f"[Executor] cancel_all_sells {symbol}: {e}")
        return n

    def order_status(self, symbol: str, order_id: str) -> str:
        try:
            o = self.exchange.fetch_order(order_id, symbol)
            return str(o.get("status", "unknown"))
        except Exception:
            return "unknown"

    def fetch_ohlcv(self, symbol: str, tf: str, limit: int = 50) -> Optional[pd.DataFrame]:
        try:
            data = self.exchange.fetch_ohlcv(symbol, tf, limit=limit)
            if not data:
                return None
            df = pd.DataFrame(data, columns=["ts","open","high","low","close","vol"])
            return df.astype(float)
        except Exception:
            return None

    # عملات كبيرة مضمونة التداول على MEXC (لا تُحجب جغرافياً)
    # العملات المضمونة فعلياً من Railway IP — فقط العملات الكبيرة جداً (top 10 عالمياً)
    # تم تقليصها بناءً على اختبار مباشر: SAND/OP/NEAR/1INCH/ALGO كلها محجوبة أيضاً
    SAFE_COINS = [
        "BTC/USDT", "ETH/USDT", "BNB/USDT", "SOL/USDT", "XRP/USDT",
        "DOGE/USDT", "ADA/USDT", "AVAX/USDT", "LTC/USDT", "TRX/USDT",
        "DOT/USDT", "LINK/USDT", "SHIB/USDT", "PEPE/USDT", "BONK/USDT",
        "WIF/USDT", "FLOKI/USDT", "SUI/USDT",
    ]

    def fetch_top_gainers(self, count: int = 50, min_pct: float = 3.0) -> list[str]:
        """
        يجلب أفضل N رابح من MEXC مباشرة.
        يُضيف SAFE_COINS كـ fallback إذا كانت الـ altcoins محجوبة.
        """
        # Tokenized stocks — محجوبة في معظم الدول
        _TOKENIZED_SUFFIXES = ("ON", "STOCK", "X")  # NVDAON, JNJSTOCK, NVDAX
        def _is_tokenized(sym: str) -> bool:
            base = sym.replace("/USDT", "")
            return any(base.endswith(s) and len(base) > len(s) + 2
                       for s in _TOKENIZED_SUFFIXES)

        try:
            tickers = self.safe_fetch_tickers()
            self._tickers_cache = tickers  # حفظ صريح للـ cache
            gainers = []
            for symbol, t in tickers.items():
                if not symbol.endswith("/USDT"):
                    continue
                if _is_tokenized(symbol):
                    continue  # تخطي Tokenized Stocks
                # تخطي العملات المحجوبة مسبقاً
                base = symbol.replace("/USDT", "")
                if base in self._geo_blocked:
                    continue
                pct = float(t.get("percentage") or t.get("change") or 0)
                vol_usd = float(t.get("quoteVolume") or 0)
                if pct >= min_pct and vol_usd > 50000:
                    gainers.append((symbol, pct, vol_usd))
            gainers.sort(key=lambda x: x[1], reverse=True)
            top = [g[0] for g in gainers[:count]]
            if top:
                _log(f"[TopGainers] 🏆 وجدت {len(top)} رابح (أعلى: {gainers[0][1]:.1f}% {gainers[0][0]})")
            else:
                _log(f"[TopGainers] ⚠️ لا رابح — سأفحص SAFE_COINS")

            # SAFE_COINS أولاً (عملات كبيرة مضمونة) — بغض النظر عن الـ gain%
            # لأن معظم الـ altcoins محجوبة جغرافياً من Railway's IP
            safe_with_gain = []
            safe_no_gain = []
            for sym in self.SAFE_COINS:
                base = sym.replace("/USDT", "")
                if base in self._geo_blocked:
                    continue
                t = tickers.get(sym, {})
                pct = float(t.get("percentage") or t.get("change") or 0)
                vol_usd = float(t.get("quoteVolume") or 0)
                if pct >= 3.0 and vol_usd > 2_000_000:  # رفعنا عتبة SAFE_COINS: 3%+ و$2M حجم
                    safe_with_gain.append(sym)
                else:
                    safe_no_gain.append(sym)  # إضافة حتى بدون gain (للـ fallback)

            # ترتيب: SAFE_COINS مع gain أولاً، ثم altcoins، ثم SAFE_COINS بدون gain
            combined = safe_with_gain + [s for s in top if s not in safe_with_gain] + safe_no_gain
            if safe_with_gain:
                _log(f"[TopGainers] 🛡️ SAFE_COINS رابحة: {safe_with_gain[:5]}")
            return combined[:count + len(safe_with_gain) + len(safe_no_gain)]
        except Exception as e:
            _log(f"[TopGainers] ❌ {e}")
            return list(self.SAFE_COINS)

    def fetch_binance_top_gainers(self, min_pct: float = 5.0, min_vol_usd: float = 2_000_000, count: int = 30) -> list[dict]:
        """
        يجلب أفضل الرابحين من Binance API (بيانات كاملة بدون حجب جغرافي).
        يُعيد قائمة عملات مرتبة حسب % الارتفاع مع فلتر الحجم.
        يتحقق من توفر العملة على MEXC قبل الإضافة.
        """
        import urllib.request as _ureq, json as _j
        try:
            url = "https://api.binance.com/api/v3/ticker/24hr"
            req = _ureq.Request(url, headers={"User-Agent": "python-bot/1.0"})
            with _ureq.urlopen(req, timeout=20) as resp:
                data = _j.loads(resp.read())
            _log(f"[S5] Binance API: {len(data)} زوج")
        except Exception as e1:
            _log(f"[S5] Binance فشل ({e1}) — تخطي S5")
            return []

        # فلتر stablecoins وعملات محظورة
        STABLES = {"USDC","USDT","BUSD","TUSD","FDUSD","DAI","USD1","USDP","USDS"}
        BANNED  = {"PNIC","GROK","MONTRA"}  # عملات متقلبة بشكل مفرط أو ذات خسائر متكررة
        # جلب الأسواق المتاحة على MEXC مرة واحدة
        try:
            mexc_markets = set(self.exchange.markets.keys())
        except Exception:
            mexc_markets = set()

        results = []
        for t in data:
            sym = t.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            if base in STABLES or base in BANNED:
                continue
            # تصفية العقود المضاعفة (Leveraged Tokens): تنتهي بـ 3L/3S/UP/DOWN أو حرف B وحده
            if (base.endswith("3L") or base.endswith("3S") or
                    base.endswith("UP") or base.endswith("DOWN") or
                    (base.endswith("B") and len(base) > 2 and base[-2].isupper())):
                continue
            # تحقق من توفر العملة على MEXC
            mexc_sym = f"{base}/USDT"
            if mexc_markets and mexc_sym not in mexc_markets:
                continue
            if base in self._geo_blocked:
                continue
            try:
                chg = float(t.get("priceChangePercent") or 0)
                vol = float(t.get("quoteVolume") or 0)
                price = float(t.get("lastPrice") or 0)
            except (ValueError, TypeError):
                continue
            if chg < min_pct or vol < min_vol_usd or price <= 0:
                continue
            results.append({"symbol": mexc_sym, "change_pct": chg, "volume_usd": vol, "price": price})

        results.sort(key=lambda x: x["change_pct"], reverse=True)
        top = results[:count]
        if top:
            _log(f"[S5] 🏆 {len(top)} رابح على Binance+MEXC — أعلاها: {top[0]['symbol']} +{top[0]['change_pct']:.1f}%")
        else:
            _log(f"[S5] ⚠️ لا رابح بمعايير S5 الآن (min={min_pct}%, vol>${min_vol_usd/1e6:.0f}M)")
        return top

    def fetch_early_movers(self, min_1h_pct: float = 2.0, min_vol_usd: float = 200_000, count: int = 15) -> list[dict]:
        """
        S6 — كشف الحركة المبكرة:
        يجلب العملات التي ارتفعت 2%+ خلال آخر ساعة واحدة فقط
        مع ارتفاع حاد في الحجم — هذا يصطادها قبل أن تظهر في Top Gainers 24h.
        """
        import urllib.request as _ureq, json as _j
        try:
            # /ticker?windowSize=1h يتطلب symbols (بدونها 400) → نأخذ أعلى 200 زوج USDT سيولةً من 24h ثم ندفعها دفعات ≤100
            def _get(u):
                rq = _ureq.Request(u, headers={"User-Agent": "python-bot/1.0"})
                with _ureq.urlopen(rq, timeout=20) as rp:
                    return _j.loads(rp.read())
            try:
                _mk = set(self.exchange.markets.keys())
            except Exception:
                _mk = set()
            t24 = _get("https://api.binance.com/api/v3/ticker/24hr")
            cand = [x for x in t24 if x.get("symbol", "").endswith("USDT")
                    and (not _mk or f"{x['symbol'][:-4]}/USDT" in _mk)]
            cand.sort(key=lambda x: float(x.get("quoteVolume") or 0), reverse=True)
            import re as _re
            syms = [x["symbol"] for x in cand if _re.fullmatch(r"[A-Z0-9_.\-]{1,50}", x["symbol"])][:200]
            data = []
            _errs = 0
            for k in range(0, len(syms), 40):
                batch = _j.dumps(syms[k:k+40], separators=(",", ":"))
                try:
                    data += _get("https://api.binance.com/api/v3/ticker?windowSize=1h&symbols="
                                 + _ureq.quote(batch))
                except Exception as _be:
                    _errs += 1
                    if _errs <= 2:
                        _body = ""
                        try:
                            _body = _be.read().decode()[:160]
                        except Exception:
                            pass
                        _log(f"[S6] دفعة فشلت: {_be} {_body}")
        except Exception as e:
            _log(f"[S6] Binance 1h فشل: {e}")
            return []

        STABLES = {"USDC","USDT","BUSD","TUSD","FDUSD","DAI","USD1","USDP","USDS"}
        BANNED  = {"PNIC","GROK","MONTRA"}  # عملات متقلبة بشكل مفرط
        try:
            mexc_markets = set(self.exchange.markets.keys())
        except Exception:
            mexc_markets = set()

        results = []
        for t in data:
            sym = t.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            if base in STABLES or base in BANNED:
                continue
            # تصفية العقود المضاعفة (Leveraged Tokens)
            if (base.endswith("3L") or base.endswith("3S") or
                    base.endswith("UP") or base.endswith("DOWN") or
                    (base.endswith("B") and len(base) > 2 and base[-2].isupper())):
                continue
            mexc_sym = f"{base}/USDT"
            if mexc_markets and mexc_sym not in mexc_markets:
                continue
            if base in self._geo_blocked:
                continue
            try:
                chg_1h  = float(t.get("priceChangePercent") or 0)
                vol_usd = float(t.get("quoteVolume") or 0)
                price   = float(t.get("lastPrice") or 0)
            except (ValueError, TypeError):
                continue
            # يجب أن يكون الارتفاع خلال ساعة (ليس 24h) وحجم كافٍ
            if chg_1h < min_1h_pct or vol_usd < min_vol_usd or price <= 0:
                continue
            results.append({
                "symbol": mexc_sym,
                "change_1h": chg_1h,
                "volume_usd": vol_usd,
                "price": price,
                "vol_ratio": vol_usd / (min_vol_usd * 2) if min_vol_usd > 0 else 1.0
            })

        # ── مصدر MEXC الأصلي: عملات غير مدرجة في Binance (مثل AT/PREDICT) ──
        try:
            _seen = {r["symbol"] for r in results}
            _bn = {t.get("symbol", "")[:-4] + "/USDT" for t in (data or [])}
            _tk = self.safe_fetch_tickers() or {}
            _cands = []
            for _sym, _t in _tk.items():
                if not _sym.endswith("/USDT") or _sym in _seen or _sym in _bn:
                    continue
                _b = _sym[:-5]
                if _b in STABLES or _b in BANNED or _b in self._geo_blocked:
                    continue
                if (_b.endswith("3L") or _b.endswith("3S") or _b.endswith("UP") or _b.endswith("DOWN")):
                    continue
                if mexc_markets and _sym not in mexc_markets:
                    continue
                _ch = float(_t.get("percentage") or 0)
                _qv = float(_t.get("quoteVolume") or 0)
                if _ch >= 3.0 and _qv >= 300_000:
                    _cands.append((_ch, _sym, _qv, float(_t.get("last") or 0)))
            _cands.sort(reverse=True)
            for _ch24, _sym, _qv, _px in _cands[:25]:
                try:
                    _df = self.fetch_ohlcv(_sym, "5m", limit=14)
                    if _df is None or len(_df) < 13:
                        continue
                    _c = _df["close"]
                    _c1h = (float(_c.iloc[-1]) / float(_c.iloc[-13]) - 1) * 100
                    if _c1h >= min_1h_pct and _px > 0:
                        results.append({"symbol": _sym, "change_1h": _c1h, "volume_usd": _qv,
                                        "price": _px, "vol_ratio": _qv / (min_vol_usd * 2),
                                        "src": "mexc"})
                except Exception:
                    continue
        except Exception as _me:
            _log(f"[S6] مصدر MEXC الأصلي: {_me}")

        results.sort(key=lambda x: x["change_1h"], reverse=True)
        top = results[:count]
        if top:
            _log(f"[S6] 🔭 {len(top)} حركة مبكرة — أعلاها: {top[0]['symbol']} +{top[0]['change_1h']:.1f}%/1h")
        else:
            _log(f"[S6] ⚪ لا حركة مبكرة (min={min_1h_pct}%/1h, vol>${min_vol_usd/1000:.0f}K)")
        return top

    def fetch_volume_anomalies(self, spike_ratio: float = 3.0) -> list[str]:
        """
        يكتشف العملات التي ارتفع حجمها فجأة أكثر من spike_ratio×
        مقارنة بمتوسط الساعة الأخيرة — كشف مبكر قبل الارتفاع.
        يستخدم بيانات الـ ticker المُخزنة لسرعة الفحص.
        """
        try:
            cached = self._tickers_cache or {}
            if not cached:
                cached = self.safe_fetch_tickers()
                self._tickers_cache = cached

            anomalies = []
            for symbol, t in cached.items():
                if not symbol.endswith("/USDT"):
                    continue
                # حجم الـ 24h الكلي
                vol_24h = float(t.get("quoteVolume") or 0)
                if vol_24h < 50000:   # حجم يومي أدنى $50K
                    continue
                # نسبة الحجم الحالية (MEXC يوفر info مع baseVolume)
                # نحسب المتوسط الساعي = vol_24h / 24
                avg_hourly = vol_24h / 24.0
                # حجم آخر ساعة من الـ info إن أمكن، وإلا نقدر
                info = t.get("info") or {}
                vol_1h = float(info.get("volume", 0) or 0)
                # إذا لم يتوفر vol_1h، نستخدم نسبة الـ 24h مقارنة بمتوسط يومي للسوق
                if vol_1h <= 0:
                    # استخدام gain_pct كمؤشر: حجم مرتفع مع gain منخفض = تراكم مبكر
                    gain = float(t.get("percentage") or t.get("change") or 0)
                    # نبحث عن عملات بها حجم كبير لكن gain لا يزال منخفضاً (قبل الحركة)
                    if vol_24h >= 200000 and abs(gain) < 5.0:
                        anomalies.append((symbol, vol_24h, gain))
                    continue

                ratio = vol_1h / avg_hourly if avg_hourly > 0 else 0
                if ratio >= spike_ratio:
                    gain = float(t.get("percentage") or t.get("change") or 0)
                    anomalies.append((symbol, ratio, gain))

            # ترتيب: الأكبر حجماً أولاً + gain لا يزال منخفضاً (فرص مبكرة)
            anomalies.sort(key=lambda x: x[1], reverse=True)
            result = [s for s, _, _ in anomalies[:80]]
            if result:
                _log(f"[VolumeAnomaly] 🌊 {len(result)} عملة حجمها شاذ")
            return result
        except Exception as e:
            _log(f"[VolumeAnomaly] ❌ {e}")
            return []

    def fetch_small_cap_spikes(self,
                               max_vol_usd: float = 2_000_000,
                               min_vol_usd: float = 30_000,
                               spike_ratio: float = 3.0,
                               min_gain:    float = 1.5,
                               max_gain:    float = 10.0,
                               count:       int   = 30) -> list[str]:
        """
        يكتشف العملات الصغيرة (حجم يومي $30K–$2M) التي:
        - ارتفع حجمها × spike_ratio في آخر ساعة
        - ارتفع سعرها min_gain% → max_gain% (لم تتشبع بعد)
        → يلتقط TLM وأمثالها في بداية الحركة قبل القنوات بـ 15-30 دقيقة
        """
        _TOKENIZED_SUFFIXES = ("ON", "STOCK", "X")
        def _is_tokenized(sym: str) -> bool:
            base = sym.replace("/USDT", "")
            return any(base.endswith(s) and len(base) > len(s) + 2
                       for s in _TOKENIZED_SUFFIXES)
        try:
            cached = self._tickers_cache or {}
            if not cached:
                cached = self.safe_fetch_tickers()
                self._tickers_cache = cached

            candidates = []
            for symbol, t in cached.items():
                if not symbol.endswith("/USDT"):
                    continue
                if _is_tokenized(symbol):
                    continue
                base = symbol.replace("/USDT", "")
                if base in self._geo_blocked or base in [
                    b.replace("/USDT", "") for b in self.SAFE_COINS
                ]:
                    continue  # SAFE_COINS لها مسار منفصل

                vol_24h = float(t.get("quoteVolume") or 0)
                # نريد العملات الصغيرة فقط
                if not (min_vol_usd <= vol_24h <= max_vol_usd):
                    continue

                gain = float(t.get("percentage") or t.get("change") or 0)
                # في نطاق الارتفاع المبكر (لم تتشبع، لم تبدأ بعد)
                if not (min_gain <= gain <= max_gain):
                    continue

                # حجم آخر ساعة (تقدير = vol_24h / 24 × نسبة الحركة)
                # إذا لم يتوفر vol_1h مباشرة، نستخدم info
                info = t.get("info") or {}
                vol_1h = float(info.get("volume", 0) or 0)
                avg_hourly = vol_24h / 24.0

                if vol_1h > 0:
                    ratio = vol_1h / avg_hourly if avg_hourly > 0 else 0
                else:
                    # تقدير: إذا كان الـ gain قوياً + vol مرتفع → على الأرجح spike
                    ratio = (gain / 3.0)  # تقدير محافظ

                if ratio >= spike_ratio:
                    candidates.append((symbol, ratio, gain, vol_24h))

            # ترتيب: أعلى ratio×gain (الأقوى والأمكر)
            candidates.sort(key=lambda x: x[1] * x[2], reverse=True)
            result = [s for s, _, _, _ in candidates[:count]]
            if result:
                _log(f"[SmallCap] 🔭 {len(result)} عملة صغيرة بحجم شاذ | "
                     f"مثال: {candidates[0][0]} ×{candidates[0][1]:.1f} +{candidates[0][2]:.1f}%")
            return result
        except Exception as e:
            _log(f"[SmallCap] ❌ {e}")
            return []

    def fetch_new_listings(self, known_symbols: set) -> list[str]:
        """
        يكتشف العملات المدرجة حديثاً بمقارنة قائمة الأسواق الحالية بالمعروفة.
        """
        try:
            # إعادة تحميل الأسواق
            markets = self.exchange.load_markets(True)
            new_ones = []
            for symbol in markets:
                if (symbol.endswith("/USDT") and
                    symbol not in known_symbols and
                    markets[symbol].get("active", True) and
                    markets[symbol].get("type", "spot") == "spot"):
                    new_ones.append(symbol)
            if new_ones:
                _log(f"[NewListings] 🆕 {len(new_ones)} عملة جديدة: {new_ones[:5]}")
            return new_ones
        except Exception as e:
            _log(f"[NewListings] ❌ {e}")
            return []

    def calc_rsi(self, symbol: str, tf: str = "1h", period: int = 14) -> float:
        """RSI لعملة (كانت مفقودة فتعطلت قائمة المراقبة)"""
        df = self.fetch_ohlcv(symbol, tf, limit=period + 30)
        if df is None or len(df) < period + 2:
            return 50.0
        return calc_rsi(df["close"], period)

    def safe_fetch_tickers(self, symbols=None) -> dict:
        """fetch_tickers مع بديل خام عند فشل ccxt (خطأ safeMarket لـ METALUSDT)"""
        try:
            return self.exchange.fetch_tickers(symbols) if symbols else self.exchange.fetch_tickers()
        except Exception as e:
            try:
                import urllib.request as _u, json as _j
                rq = _u.Request("https://api.mexc.com/api/v3/ticker/24hr",
                                headers={"User-Agent": "python-bot/1.0"})
                with _u.urlopen(rq, timeout=15) as rp:
                    raw = _j.loads(rp.read())
                out = {}
                for x in raw:
                    sym = x.get("symbol", "")
                    if not sym.endswith("USDT") or not sym.isascii():
                        continue
                    key = f"{sym[:-4]}/USDT"
                    if symbols and key not in symbols:
                        continue
                    out[key] = {
                        "symbol": key,
                        "last": float(x.get("lastPrice") or 0),
                        "percentage": float(x.get("priceChangePercent") or 0) * 100,  # MEXC تُرجعها كنسبة (0.012 = 1.2%)
                        "quoteVolume": float(x.get("quoteVolume") or 0),
                        "baseVolume": float(x.get("volume") or 0),
                        "info": x,
                    }
                _log(f"[Tickers] ↩️ بديل خام MEXC ({len(out)} زوج) بعد خطأ ccxt: {str(e)[:60]}")
                return out
            except Exception as e2:
                _log(f"[Tickers] ❌ فشل ccxt والبديل: {e2}")
                raise e

    def check_liquidity(self, symbol: str, capital: float):
        """فحص السيولة: الفارق السعري وعمق الدفتر ضمن 1% — يفشل مفتوحاً عند الخطأ.
        يُعيد (ok, reason, spread_pct)"""
        try:
            ob = self.exchange.fetch_order_book(symbol, 50)
            bids, asks = ob.get("bids", []) or [], ob.get("asks", []) or []
            if not bids or not asks:
                return False, "دفتر الأوامر فارغ", 0.0
            bid, ask = float(bids[0][0]), float(asks[0][0])
            spread = (ask - bid) / ask * 100 if ask > 0 else 0.0
            ask_depth = sum(float(p) * float(q) for p, q in asks if float(p) <= ask * 1.01)
            bid_depth = sum(float(p) * float(q) for p, q in bids if float(p) >= bid * 0.99)
            max_spread = float(os.environ.get("ENTRY_MAX_SPREAD_PCT", "0.8"))
            am = float(os.environ.get("LIQ_ASK_MULT", "3"))
            bm = float(os.environ.get("LIQ_BID_MULT", "2"))
            if spread > max_spread:
                return False, f"الفارق {spread:.2f}% > {max_spread:.1f}%", spread
            if ask_depth < capital * am:
                return False, f"عمق الشراء ${ask_depth:.0f} < ${capital*am:.0f}", spread
            if bid_depth < capital * bm:
                return False, f"عمق البيع ${bid_depth:.0f} < ${capital*bm:.0f} (الخروج صعب)", spread
            return True, "", spread
        except Exception:
            return True, "", 0.0

    def get_orderbook_pressure(self, symbol: str, depth: int = 20) -> float:
        """
        يحسب نسبة ضغط الشراء/البيع من دفتر الأوامر.
        ratio > 1.5 = ضغط شراء قوي ← إشارة إيجابية
        """
        try:
            ob = self.exchange.fetch_order_book(symbol, depth)
            bids_vol = sum(b[1] for b in ob.get("bids", [])[:depth])
            asks_vol = sum(a[1] for a in ob.get("asks", [])[:depth])
            if asks_vol <= 0:
                return 1.0
            return bids_vol / asks_vol
        except Exception:
            return 1.0


# ══════════════════════════════════════════════════════════════
# INDICATORS
# ══════════════════════════════════════════════════════════════
def calc_rsi(closes: pd.Series, period: int = 14) -> float:
    delta = closes.diff()
    gain  = delta.clip(lower=0).rolling(period).mean()
    loss  = (-delta.clip(upper=0)).rolling(period).mean().replace(0, 1e-9)
    rs    = gain / loss
    rsi   = 100 - 100 / (1 + rs)
    return float(rsi.iloc[-1]) if len(rsi) >= period else 50.0

def calc_ema(closes: pd.Series, period: int) -> float:
    return float(closes.ewm(span=period, adjust=False).mean().iloc[-1])

def calc_macd(closes: pd.Series,
              fast: int = 12, slow: int = 26, signal: int = 9
              ) -> tuple[float, float, float]:
    """
    يحسب MACD ويُعيد (macd_line, signal_line, histogram).
    histogram > 0  = زخم صاعد ✅
    histogram < 0  = زخم هابط ❌
    """
    if len(closes) < slow + signal:
        return 0.0, 0.0, 0.0
    ema_fast   = closes.ewm(span=fast,   adjust=False).mean()
    ema_slow   = closes.ewm(span=slow,   adjust=False).mean()
    macd_line  = ema_fast - ema_slow
    signal_ln  = macd_line.ewm(span=signal, adjust=False).mean()
    histogram  = macd_line - signal_ln
    return (float(macd_line.iloc[-1]),
            float(signal_ln.iloc[-1]),
            float(histogram.iloc[-1]))


def calc_bollinger(closes: pd.Series, period: int = 20, std_dev: float = 2.0) -> tuple[float, float, float]:
    """
    Bollinger Bands — يُعيد (upper, middle, lower).
    السعر قرب الحد العلوي (>95%) = تشبع شرائي ⚠️
    السعر قرب الحد السفلي (<5%)  = تشبع بيعي / فرصة ✅
    %B = (price - lower) / (upper - lower)
    """
    if len(closes) < period:
        last = float(closes.iloc[-1]) if len(closes) > 0 else 0.0
        return last, last, last
    sma   = closes.rolling(period).mean()
    std   = closes.rolling(period).std()
    upper = sma + std_dev * std
    lower = sma - std_dev * std
    return float(upper.iloc[-1]), float(sma.iloc[-1]), float(lower.iloc[-1])


def calc_vwap(df: pd.DataFrame) -> float:
    """
    VWAP (Volume Weighted Average Price) — سعر التوازن الحقيقي.
    السعر > VWAP = ترند صاعد ✅ (المشترون مسيطرون)
    السعر < VWAP = ترند هابط ❌ (البائعون مسيطرون)
    """
    try:
        if df is None or len(df) < 3:
            return 0.0
        typical = (df["high"] + df["low"] + df["close"]) / 3
        vwap = (typical * df["vol"]).cumsum() / df["vol"].cumsum()
        return float(vwap.iloc[-1])
    except Exception:
        return 0.0


def calc_stoch_rsi(closes: pd.Series, rsi_period: int = 14, stoch_period: int = 14) -> tuple[float, float]:
    """
    Stochastic RSI — أحساس من RSI العادي لتحولات الزخم.
    يُعيد (K, D) — القيم بين 0-100.
    K > 80 = تشبع شرائي، K < 20 = تشبع بيعي / فرصة
    K تقطع D من تحت للأعلى = إشارة شراء
    """
    if len(closes) < rsi_period + stoch_period:
        return 50.0, 50.0
    # احسب RSI لكل نقطة
    delta = closes.diff()
    gain  = delta.clip(lower=0).rolling(rsi_period).mean()
    loss  = (-delta.clip(upper=0)).rolling(rsi_period).mean().replace(0, 1e-9)
    rsi_series = 100 - 100 / (1 + gain / loss)
    # احسب Stoch على RSI
    rsi_min = rsi_series.rolling(stoch_period).min()
    rsi_max = rsi_series.rolling(stoch_period).max()
    denom   = (rsi_max - rsi_min).replace(0, 1e-9)
    k_line  = 100 * (rsi_series - rsi_min) / denom
    d_line  = k_line.rolling(3).mean()
    return float(k_line.iloc[-1]) if not pd.isna(k_line.iloc[-1]) else 50.0, \
           float(d_line.iloc[-1]) if not pd.isna(d_line.iloc[-1]) else 50.0


def check_ema_cross(df: pd.DataFrame, fast: int = 9, slow: int = 21) -> str:
    """
    يفحص تقاطع EMA:
    'bullish'  — EMA_fast > EMA_slow  (ترند صاعد) ✅
    'bearish'  — EMA_fast < EMA_slow  (ترند هابط) ❌
    'neutral'  — البيانات غير كافية
    """
    if df is None or len(df) < slow + 5:
        return "neutral"
    closes = df["close"]
    ema_f = closes.ewm(span=fast,  adjust=False).mean()
    ema_s = closes.ewm(span=slow,  adjust=False).mean()
    # التقاطع الأخير: EMA_fast انتقل من أسفل EMA_slow إلى أعلاها (cross up)
    if float(ema_f.iloc[-1]) > float(ema_s.iloc[-1]):
        return "bullish"
    return "bearish"


# ══════════════════════════════════════════════════════════════
# AI ADVISOR
# ══════════════════════════════════════════════════════════════
class AIAdvisor:
    URL = "https://api.deepseek.com/v1/chat/completions"

    def __init__(self, cfg: Config):
        self.cfg = cfg

    async def approve(self, session: aiohttp.ClientSession,
                      symbol: str, strategy: str,
                      rsi: float, gain_pct: float, vol_ratio: float,
                      signal_source: str = "scan") -> str:
        if not self.cfg.ai_enabled or not self.cfg.deepseek_api_key:
            return "approve"
        source_note = f" (مصدر: {signal_source})" if signal_source != "scan" else ""
        prompt = (
            f"عملة {symbol} على MEXC — استراتيجية {strategy}{source_note}.\n"
            f"RSI={rsi:.0f} | ارتفاع={gain_pct:.1f}% | حجم×{vol_ratio:.1f}\n"
            "هل تدخل الصفقة؟ أجب بكلمة واحدة فقط: approve أو reject"
        )
        try:
            async with session.post(
                self.URL,
                json={
                    "model": self.cfg.deepseek_model,
                    "max_tokens": 10,
                    "temperature": 0.1,
                    "messages": [{"role": "user", "content": prompt}],
                },
                headers={"Authorization": f"Bearer {self.cfg.deepseek_api_key}"},
                timeout=aiohttp.ClientTimeout(total=8),
            ) as r:
                if r.status == 200:
                    data = await r.json()
                    text = data["choices"][0]["message"]["content"].strip().lower()
                    HEALTH.ok("DeepSeek AI")
                    if "approve" in text:
                        return "approve"
                    if "reject" in text:
                        return "reject"
                else:
                    HEALTH.fail("DeepSeek AI", f"status={r.status}")
                    self._ai_fail = getattr(self, "_ai_fail", 0) + 1
                    if self._ai_fail <= 3 or self._ai_fail % 20 == 0:
                        _log(f"[AI] ⚠️ DeepSeek status={r.status} — موافقة افتراضية (#{self._ai_fail}) {(await r.text())[:100]}")
        except Exception as e:
            _log(f"[AI] timeout/error: {e}")
        return "approve"

    async def smart_report(self, session: aiohttp.ClientSession,
                           balance: float, slots_used: int, max_slots: int,
                           monthly: dict) -> str:
        if not self.cfg.deepseek_api_key:
            return ""
        prompt = (
            f"بوت تداول MEXC — الحالة:\n"
            f"رصيد: ${balance:.2f} | صفقات نشطة: {slots_used}/{max_slots}\n"
            f"الشهر: {monthly['total']} صفقة | ربح: ${monthly['pnl']:.2f} | "
            f"Win rate: {monthly['winrate']}%\n"
            "اكتب تقرير حالة مختصر (3-4 جمل) بالعربية يذكر التوصية الرئيسية."
        )
        try:
            async with session.post(
                self.URL,
                json={
                    "model": self.cfg.deepseek_model,
                    "max_tokens": 300,
                    "temperature": 0.4,
                    "messages": [{"role": "user", "content": prompt}],
                },
                headers={"Authorization": f"Bearer {self.cfg.deepseek_api_key}"},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                if r.status == 200:
                    data = await r.json()
                    return data["choices"][0]["message"]["content"].strip()
        except Exception:
            pass
        return ""


# ══════════════════════════════════════════════════════════════
# TELEGRAM — queue ذكي، رسائل مهمة فقط
# ══════════════════════════════════════════════════════════════
_tg_last_sent:  float = 0.0
_tg_lock:       asyncio.Lock = None
_tg_queue:      asyncio.Queue = None
_tg_worker_running: bool = False

# أنواع الرسائل المقبولة فقط (تصفية صارمة)
TG_IMPORTANT = {"trade_open", "trade_close", "alert_rocket", "alert_nofunds", "source_health"}

def _get_tg_lock():
    global _tg_lock
    if _tg_lock is None:
        _tg_lock = asyncio.Lock()
    return _tg_lock

def _get_tg_queue():
    global _tg_queue
    if _tg_queue is None:
        _tg_queue = asyncio.Queue(maxsize=20)
    return _tg_queue

async def _tg_worker(token: str, chat_id: str):
    """Worker يُرسل من الـ queue بتسلسل"""
    global _tg_worker_running, _tg_last_sent
    _tg_worker_running = True
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    while True:
        try:
            text = await asyncio.wait_for(_get_tg_queue().get(), timeout=60)
            if text is None:
                break
            # فاصل إجباري 4 ثانية بين الرسائل
            elapsed = time.time() - _tg_last_sent
            if elapsed < 4.0:
                await asyncio.sleep(4.0 - elapsed)
            # محاولة الإرسال
            for attempt in range(3):
                try:
                    conn = aiohttp.TCPConnector(ssl=True, limit=2, force_close=True)
                    async with aiohttp.ClientSession(connector=conn) as s:
                        resp = await s.post(url,
                            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
                            timeout=aiohttp.ClientTimeout(total=20, connect=8))
                        body = await resp.text()
                        if resp.status == 200:
                            _tg_last_sent = time.time()
                            _log("[TG] ✅ أُرسلت")
                            break
                        if resp.status == 429:
                            wait = _json.loads(body).get("parameters", {}).get("retry_after", 30)
                            _log(f"[TG] ⏳ {wait}ث rate-limit")
                            await asyncio.sleep(wait + 2)
                        elif resp.status in (400, 401, 403):
                            _log(f"[TG] ❌ خطأ دائم {resp.status}")
                            break
                        else:
                            await asyncio.sleep(5)
                except Exception as e:
                    _log(f"[TG] ❌ attempt {attempt+1}: {type(e).__name__}: {str(e)[:50]}")
                    await asyncio.sleep(5)
        except asyncio.TimeoutError:
            continue
        except Exception as e:
            _log(f"[TG] worker error: {e}")
            await asyncio.sleep(5)

async def tg_send(token: str, chat_id: str, text: str, msg_type: str = "misc"):
    """إرسال رسالة Telegram — يقبل فقط الأنواع المهمة"""
    if not token or not chat_id:
        return
    # تصفية: فقط الأنواع المهمة
    if msg_type not in TG_IMPORTANT:
        return
    if len(text) > 4000:
        text = text[:4000] + "\n..."
    global _tg_worker_running
    if not _tg_worker_running:
        asyncio.create_task(_tg_worker(token, chat_id))
    q = _get_tg_queue()
    if not q.full():
        await q.put(text)
    else:
        _log("[TG] ⚠️ queue ممتلئ — رسالة تُجاهل")


# ══════════════════════════════════════════════════════════════
# SIGNAL AGGREGATOR — يجمع الإشارات من كل المصادر
# ══════════════════════════════════════════════════════════════
class SignalAggregator:
    """
    يجمع إشارات من مصادر متعددة ويرتّبها حسب الأولوية.
    يُشغَّل كل 30 ثانية ويُحدّث قائمة "العملات المرشّحة".
    """

    def __init__(self, cfg: Config, ex: Executor, db: TradeDB,
                 news: "CryptoPanicFilter" = None):
        self.cfg   = cfg
        self.ex    = ex
        self.db    = db
        self.news  = news   # CryptoPanic للإشارات الإيجابية

        # الأولويات المرشحة (symbol → score)
        self._candidates: dict[str, float] = {}
        self._lock = threading.Lock()

        # تتبع القوائم
        self._known_symbols: set = set()
        self._trending_coins: set = set()   # CoinGecko
        self._last_coingecko: float = 0.0
        self._new_listings_seen: set = set()

    async def refresh(self, session: aiohttp.ClientSession):
        """تحديث شامل للإشارات — يُنادى كل دورة scan"""
        candidates: dict[str, float] = {}

        # 1. Top Gainers (أعلى الرابحين) — الأسرع والأهم
        if self.cfg.top_gainers_enabled:
            gainers = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.fetch_top_gainers,
                self.cfg.top_gainers_count, self.cfg.top_gainers_min_pct
            )
            for sym in gainers:
                candidates[sym] = candidates.get(sym, 0) + 10  # وزن عالٍ

        # 2. CoinGecko Trending — كل 4 ساعات
        if self.cfg.coingecko_enabled:
            now = time.time()
            if now - self._last_coingecko > self.cfg.coingecko_hours * 3600:
                trending = await self._fetch_coingecko_trending(session)
                self._trending_coins = trending
                self._last_coingecko = now
                if trending:
                    _log(f"[CoinGecko] 🌐 Trending: {', '.join(list(trending)[:5])}")
            # إضافة العملات الرائجة بوزن متوسط
            for sym in self._trending_coins:
                mexc_sym = f"{sym.upper()}/USDT"
                if mexc_sym in self.ex.exchange.markets:
                    candidates[mexc_sym] = candidates.get(mexc_sym, 0) + 5

        # 2b. DexScreener — عملات رائجة على DEX وموجودة على MEXC
        _dx = getattr(self, "dex", None)
        if _dx:
            for sym in _dx.symbols():
                mexc_sym = f"{sym}/USDT"
                if mexc_sym in self.ex.exchange.markets:
                    candidates[mexc_sym] = candidates.get(mexc_sym, 0) + 8

        # 3. New Listings — عملات جديدة (فرصة ضخمة)
        if self.cfg.new_listings_enabled:
            if not self._known_symbols:
                self._known_symbols = set(self.ex.exchange.markets.keys())
            new_syms = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.fetch_new_listings, self._known_symbols
            )
            for sym in new_syms:
                if sym not in self._new_listings_seen:
                    self._new_listings_seen.add(sym)
                    self._known_symbols.add(sym)
                    candidates[sym] = candidates.get(sym, 0) + 20  # وزن أعلى — عملة جديدة!

        # 4. Volume Anomalies — حجم ضخم مفاجئ
        if self.cfg.vol_anomaly_enabled:
            anomalies = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.fetch_volume_anomalies, self.cfg.vol_anomaly_spike
            )
            for sym in anomalies:
                candidates[sym] = candidates.get(sym, 0) + 7

        # 5. CryptoPanic Bullish — أخبار إيجابية = وزن إضافي
        if self.news and self.cfg.cryptopanic_enabled and self.cfg.cryptopanic_bullish_signal:
            bullish_bases = self.news.get_bullish_symbols()
            for base in bullish_bases:
                mexc_sym = f"{base}/USDT"
                if mexc_sym in self.ex.exchange.markets:
                    candidates[mexc_sym] = candidates.get(mexc_sym, 0) + 8  # وزن عالٍ
                    _log(f"[News🟢] {mexc_sym}: خبر إيجابي → وزن +8")

        # 7. Small Cap Volume Spike — العملات الصغيرة المتحركة مبكراً
        small_cap_syms = []
        if self.cfg.small_cap_enabled:
            small_cap_syms = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.fetch_small_cap_spikes,
                self.cfg.small_cap_max_vol,
                self.cfg.small_cap_min_vol,
                self.cfg.small_cap_spike,
                self.cfg.small_cap_min_gain,
                self.cfg.small_cap_max_gain,
                self.cfg.small_cap_count,
            )
            for sym in small_cap_syms:
                candidates[sym] = candidates.get(sym, 0) + 12  # وزن مرتفع — اكتشاف مبكر

        # 8. SAFE_COINS — مضمونة التداول، أضفها دائماً بوزن متوسط
        for sym in self.ex.SAFE_COINS:
            base = sym.replace("/USDT", "")
            if base not in self.ex._geo_blocked:
                candidates[sym] = candidates.get(sym, 0) + 3  # وزن منخفض كـ fallback

        # 9. تحديث القائمة المدمجة
        with self._lock:
            self._candidates = candidates

        total = len(candidates)
        if total:
            _log(f"[SignalAgg] 📡 {total} مرشح | "
                 f"Gainers:{len(gainers) if self.cfg.top_gainers_enabled else 0} "
                 f"SmallCap:{len(small_cap_syms)} "
                 f"Trending:{len(self._trending_coins)} "
                 f"New:{len(self._new_listings_seen)}")

    def get_priority_symbols(self) -> list[tuple[str, float]]:
        """يُعيد العملات مرتّبة حسب الأولوية (الأعلى score أولاً)"""
        with self._lock:
            ranked = sorted(self._candidates.items(), key=lambda x: x[1], reverse=True)
            return ranked

    def is_new_listing(self, symbol: str) -> bool:
        return symbol in self._new_listings_seen

    async def _fetch_coingecko_trending(self, session: aiohttp.ClientSession) -> set:
        """يجلب أكثر 7 عملات بحثاً على CoinGecko + Top Gainers (24h)"""
        symbols = set()
        # ── Trending Search ──
        try:
            async with session.get(
                "https://api.coingecko.com/api/v3/search/trending",
                headers=_cg_headers(),
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status == 200:
                    data = await r.json()
                    for c in data.get("coins", [])[:7]:
                        sym = c.get("item", {}).get("symbol", "").upper()
                        if sym:
                            symbols.add(sym)
        except Exception as e:
            _log(f"[CoinGecko] ⚠️ trending: {e}")

        # ── Top Gainers (24h) — مفيد جداً كإشارة S4 ──
        if self.cfg.coingecko_gainers_enabled:
            try:
                async with session.get(
                    "https://api.coingecko.com/api/v3/coins/markets",
                    headers=_cg_headers(),
                    params={
                        "vs_currency": "usd",
                        "order": "percent_change_24h_desc",
                        "per_page": "20",
                        "page": "1",
                        "price_change_percentage": "1h,24h",
                    },
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as r:
                    if r.status == 200:
                        data = await r.json()
                        gainers_added = 0
                        for coin in data:
                            sym = coin.get("symbol", "").upper()
                            change_1h  = float(coin.get("price_change_percentage_1h_in_currency") or 0)
                            change_24h = float(coin.get("price_change_percentage_24h") or 0)
                            # فرصة S4: ارتفاع 1h متوسط + 24h إيجابي → تراكم مبكر
                            if 0.5 <= change_1h <= 8.0 and change_24h > 0 and sym:
                                symbols.add(sym)
                                gainers_added += 1
                        if gainers_added:
                            _log(f"[CoinGecko] 📈 {gainers_added} عملة رابحة مضافة كمرشح S4")
            except Exception as e:
                _log(f"[CoinGecko] ⚠️ gainers: {e}")

        return symbols


# ══════════════════════════════════════════════════════════════
# BINANCE LISTING MONITOR — أقوى إشارة (مجانية تماماً)
# ══════════════════════════════════════════════════════════════
class BinanceListingMonitor:
    """
    يراقب RSS الرسمي لـ Binance للإعلانات الجديدة.
    عند إدراج عملة جديدة على Binance → شراء فوري على MEXC
    (العملة ترتفع 50-200% خلال ساعة على MEXC)
    """
    RSS_URL = "https://www.binance.com/en/support/announcement/new-cryptocurrency-listing?c=48&navId=48"
    API_URL = "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&pageNo=1&pageSize=5&catalogId=48"

    def __init__(self, cfg: Config, ex: Executor):
        self.cfg = cfg
        self.ex  = ex
        self._seen_titles: set = set()
        self._new_symbols: list = []   # عملات جديدة مكتشفة
        self._lock = threading.Lock()
        self._last_check: float = 0

    async def check(self, session: aiohttp.ClientSession) -> list[str]:
        """يتحقق من إعلانات Binance — يُعيد قائمة عملات جديدة"""
        if not self.cfg.binance_listing_enabled:
            return []
        now = time.time()
        if now - self._last_check < self.cfg.binance_listing_interval:
            # أعد الرموز المكتشفة مؤخراً
            with self._lock:
                return list(self._new_symbols)
        self._last_check = now

        new_symbols = []
        try:
            async with session.get(
                self.API_URL,
                timeout=aiohttp.ClientTimeout(total=10),
                headers={"User-Agent": "Mozilla/5.0"},
            ) as r:
                if r.status != 200:
                    return []
                data = await r.json()
                articles = data.get("data", {}).get("articles", []) or []
                for art in articles:
                    title = art.get("title", "")
                    if title in self._seen_titles:
                        continue
                    self._seen_titles.add(title)
                    # استخراج رمز العملة من العنوان
                    sym = self._extract_symbol(title)
                    if sym:
                        mexc_pair = f"{sym}/USDT"
                        if mexc_pair in self.ex.exchange.markets:
                            new_symbols.append(mexc_pair)
                            _log(f"[Binance📢] 🔥 إدراج جديد رُصد: {sym} — شراء فوري على MEXC!")
        except Exception as e:
            _log(f"[Binance📢] ⚠️ {e}")

        with self._lock:
            # الاحتفاظ بالرموز لمدة دورة واحدة فقط
            self._new_symbols = new_symbols
        return new_symbols

    @staticmethod
    def _extract_symbol(title: str) -> str:
        """يستخرج رمز العملة من عنوان الإعلان مثل 'Binance Will List XYZ (XYZ)'"""
        import re
        # نمط 1: (XYZ) في نهاية العنوان
        m = re.search(r'\(([A-Z]{2,10})\)\s*$', title)
        if m:
            return m.group(1)
        # نمط 2: "Will List XYZ"
        m = re.search(r'[Ll]ist\s+([A-Z]{2,10})', title)
        if m:
            return m.group(1)
        return ""


# ══════════════════════════════════════════════════════════════
# FUNDING RATE DETECTOR — كشف Short Squeeze
# ══════════════════════════════════════════════════════════════
class FundingRateDetector:
    """
    يفحص Funding Rate من MEXC Futures (مجاني).
    Funding سالب جداً = الجميع يراهن هبوطاً = Short Squeeze قادم = فرصة شراء!
    """
    MEXC_FUNDING_URL = "https://contract.mexc.com/api/v1/contract/funding_rate"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._cache: dict[str, float] = {}   # symbol → funding_rate
        self._last_refresh: float = 0

    async def refresh(self, session: aiohttp.ClientSession):
        """يحدث الـ funding rates كل 5 دقائق"""
        if not self.cfg.funding_rate_enabled:
            return
        now = time.time()
        if now - self._last_refresh < 300:
            return
        self._last_refresh = now
        try:
            async with session.get(
                self.MEXC_FUNDING_URL,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status != 200:
                    return
                data = await r.json()
                items = data.get("data", []) or []
                cache = {}
                for item in items:
                    sym = item.get("symbol", "").replace("_", "/").replace("USDT", "/USDT")
                    # تحويل MX_BTCUSDT → BTC/USDT
                    sym = sym.replace("MX_", "").replace("USDT", "").rstrip("/")
                    if sym:
                        rate = float(item.get("fundingRate", 0))
                        cache[sym + "/USDT"] = rate
                self._cache = cache
                negative = {s: r for s, r in cache.items() if r <= self.cfg.funding_rate_threshold}
                if negative:
                    top = sorted(negative.items(), key=lambda x: x[1])[:5]
                    _log(f"[Funding] 📉 Squeeze candidates: " +
                         ", ".join(f"{s}={r:.4f}" for s, r in top))
        except Exception as e:
            _log(f"[Funding] ⚠️ {e}")

    def is_squeeze_candidate(self, symbol: str) -> bool:
        """يُعيد True إذا كان Funding Rate سالب جداً (فرصة Short Squeeze)"""
        if not self.cfg.funding_rate_enabled:
            return False
        rate = self._cache.get(symbol, 0)
        return rate <= self.cfg.funding_rate_threshold

    def get_rate(self, symbol: str) -> float:
        return self._cache.get(symbol, 0.0)

    def is_crowded_long(self, symbol: str) -> bool:
        """Funding موجب عالٍ = الجميع شراء = خطر انعكاس"""
        if not self.cfg.funding_rate_enabled:
            return False
        return self._cache.get(symbol, 0.0) >= float(os.environ.get("FUNDING_CROWDED", "0.0008"))


# ══════════════════════════════════════════════════════════════
# CRYPTOPANIC NEWS FILTER — فلتر الأخبار السلبية
# ══════════════════════════════════════════════════════════════
class CryptoPanicFilter:
    """
    يفلتر الأخبار السلبية قبل الدخول — يمنع الشراء وقت الأخبار الحمراء.
    محسّن: يكتشف أيضاً الأخبار الإيجابية كإشارة شراء مبكرة.
    مجاني بدون مفتاح (بيانات محدودة) أو بمفتاح مجاني (أفضل).
    """
    BASE_URL = "https://cryptopanic.com/api/v1/posts/"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._negative_coins: set = set()  # عملات عليها أخبار سلبية حالية
        self._bullish_coins:  set = set()  # عملات عليها أخبار إيجابية 🟢
        self._last_refresh: float = 0

    RSS_FEEDS = (
        "https://www.coindesk.com/arc/outboundfeeds/rss/",
        "https://cointelegraph.com/rss",
        "https://decrypt.co/feed",
    )
    NEG_WORDS = ("hack", "exploit", "delist", "lawsuit", "sues", "sec charges", "rug pull", "scam",
                 "insolven", "bankrupt", "halts withdraw", "stolen", "drained", "breach", "fraud", "ban ")
    NAME_MAP = {"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL", "ripple": "XRP", "dogecoin": "DOGE",
                "cardano": "ADA", "polkadot": "DOT", "avalanche": "AVAX", "chainlink": "LINK",
                "shiba": "SHIB", "pepe": "PEPE", "sui ": "SUI", "tron": "TRX", "litecoin": "LTC",
                "toncoin": "TON", "near protocol": "NEAR", "aptos": "APT", "arbitrum": "ARB"}
    STOP = {"SEC", "ETF", "CEO", "USD", "USA", "FBI", "DOJ", "NFT", "DEX", "CEX", "DAO", "ICO", "IPO", "FUD",
            "CFTC", "EU", "UK", "AI", "US", "FED", "GDP", "CPI", "ATH", "DEFI", "WEB3", "API"}

    def rss_enabled(self) -> bool:
        return os.environ.get("NEWS_RSS_ENABLED", "true").lower() == "true"

    async def _fetch_rss(self, session: aiohttp.ClientSession):
        """بديل مجاني بلا مفتاح: عناوين RSS السلبية → عملات يُمنع الدخول فيها"""
        import xml.etree.ElementTree as ET, re as _re
        coins: set = set()
        ok = 0
        for url in self.RSS_FEEDS:
            try:
                async with session.get(url, headers={"User-Agent": "Mozilla/5.0"},
                                       timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status != 200:
                        continue
                    root = ET.fromstring(await r.text())
                ok += 1
                for it in root.iter("item"):
                    title = (it.findtext("title") or "")
                    low = title.lower() + " "
                    if not any(w in low for w in self.NEG_WORDS):
                        continue
                    for name, sym in self.NAME_MAP.items():
                        if name in low:
                            coins.add(sym)
                    for tok in _re.findall(r"\b[A-Z]{2,10}\b", title):
                        if tok not in self.STOP:
                            coins.add(tok)
            except Exception as e:
                _log(f"[NewsRSS] ⚠️ {url.split('/')[2]}: {str(e)[:60]}")
        if ok:
            HEALTH.ok("أخبار RSS")
            coins -= {"BTC", "ETH"}   # أخبار الكبار تخص السوق كله ولا تمنع عملة بعينها
            self._negative_coins = coins
            _log(f"[NewsRSS] 📰 {ok}/{len(self.RSS_FEEDS)} مصادر | {len(coins)} عملة بخبر سلبي"
                 + (f": {', '.join(sorted(coins)[:8])}" if coins else ""))
        else:
            HEALTH.fail("أخبار RSS", "كل المصادر فشلت")
            _log("[NewsRSS] ❌ كل مصادر RSS فشلت")

    async def refresh(self, session: aiohttp.ClientSession):
        """يحدث الأخبار كل 10 دقائق — سلبية وإيجابية"""
        now = time.time()
        if now - self._last_refresh < 600:
            return
        if self.rss_enabled():
            self._last_refresh = now
            await self._fetch_rss(session)
        if not self.cfg.cryptopanic_enabled:
            return
        self._last_refresh = now

        # ── جلب الأخبار السلبية ──
        await self._fetch_filter(session, "negative")
        # ── جلب الأخبار الإيجابية (إشارة شراء) ──
        if self.cfg.cryptopanic_bullish_signal:
            await self._fetch_filter(session, "bullish")

    async def _fetch_filter(self, session: aiohttp.ClientSession, filter_type: str):
        params = {"filter": filter_type, "public": "true", "kind": "news"}
        if self.cfg.cryptopanic_api_key:
            params["auth_token"] = self.cfg.cryptopanic_api_key
        try:
            async with session.get(
                self.BASE_URL,
                params=params,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status != 200:
                    return
                data = await r.json()
                coins: set = set()
                for post in data.get("results", []):
                    for currency in post.get("currencies", []):
                        sym = currency.get("code", "").upper()
                        if sym:
                            coins.add(sym)
                if filter_type == "negative":
                    self._negative_coins = coins
                    if coins:
                        _log(f"[News🔴] {len(coins)} عملة بأخبار سلبية (منع الدخول)")
                else:  # bullish
                    self._bullish_coins = coins
                    if coins:
                        _log(f"[News🟢] {len(coins)} عملة بأخبار إيجابية → إشارة شراء: {', '.join(list(coins)[:5])}")
        except Exception as e:
            _log(f"[News] ⚠️ {filter_type}: {e}")

    def is_blocked(self, symbol: str) -> bool:
        """يُعيد True إذا كانت العملة عليها أخبار سلبية"""
        if not (self.rss_enabled() or (self.cfg.cryptopanic_enabled and self.cfg.cryptopanic_block_negative)):
            return False
        base = symbol.split("/")[0].upper()
        return base in self._negative_coins

    def is_bullish(self, symbol: str) -> bool:
        """يُعيد True إذا كان هناك خبر إيجابي للعملة (إشارة شراء مبكرة)"""
        if not self.cfg.cryptopanic_enabled or not self.cfg.cryptopanic_bullish_signal:
            return False
        base = symbol.split("/")[0].upper()
        return base in self._bullish_coins

    def get_bullish_symbols(self) -> set:
        """كل العملات ذات الأخبار الإيجابية"""
        return self._bullish_coins.copy()


# ══════════════════════════════════════════════════════════════
# LUNARCRUSH SOCIAL SIGNAL (اختياري — يتطلب مفتاح API)
# ══════════════════════════════════════════════════════════════
class LunarCrushSignal:
    """
    يجلب Galaxy Score + Social Volume من LunarCrush.
    ارتفاع مفاجئ في Social Score = إشارة مبكرة قبل السعر.
    مجاني: 100 طلب/يوم — يُفعّل فقط إذا كان API key موجوداً.
    """
    BASE_URL = "https://lunarcrush.com/api4/public/coins/list/v2"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._scores: dict[str, float] = {}   # symbol → galaxy_score
        self._last_refresh: float = 0

    async def refresh(self, session: aiohttp.ClientSession):
        """يحدث النتائج كل ساعة (توفيراً للطلبات المجانية)"""
        if not self.cfg.lunarcrush_enabled or not self.cfg.lunarcrush_api_key:
            return
        now = time.time()
        if now - self._last_refresh < 3600:
            return
        self._last_refresh = now
        try:
            async with session.get(
                self.BASE_URL,
                headers={"Authorization": f"Bearer {self.cfg.lunarcrush_api_key}"},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                if r.status != 200:
                    _log(f"[LunarCrush] ⚠️ status={r.status}")
                    return
                data = await r.json()
                scores = {}
                for coin in data.get("data", []):
                    sym = coin.get("symbol", "").upper()
                    score = float(coin.get("galaxy_score", 0))
                    if sym:
                        scores[sym] = score
                self._scores = scores
                top = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:5]
                _log(f"[LunarCrush🌙] Top: " + ", ".join(f"{s}={sc:.0f}" for s, sc in top))
        except Exception as e:
            _log(f"[LunarCrush] ⚠️ {e}")

    def get_score(self, symbol: str) -> float:
        base = symbol.split("/")[0].upper()
        return self._scores.get(base, 0.0)

    def is_hot(self, symbol: str) -> bool:
        return self.get_score(symbol) >= self.cfg.lunarcrush_min_score


# ══════════════════════════════════════════════════════════════
# FEAR & GREED INDEX  (alternative.me — مجاني بالكامل)
# ══════════════════════════════════════════════════════════════
class FearGreedIndex:
    """
    مؤشر الخوف والجشع من alternative.me
    0–24   = Extreme Fear   ← أفضل وقت للشراء (أسعار قاع)
    25–49  = Fear           ← شراء بحذر
    50–74  = Greed          ← طبيعي
    75–100 = Extreme Greed  ← سوق محموم → تقليل أحجام
    يتجدد مرة كل ساعة.
    """
    URL = "https://api.alternative.me/fng/?limit=1"

    def __init__(self):
        self._value: int   = 50   # افتراضي: Neutral
        self._label: str   = "Neutral"
        self._last_refresh: float = 0.0
        self._refresh_interval: float = 3600.0  # ساعة واحدة

    async def refresh(self, session: aiohttp.ClientSession):
        now = time.time()
        if now - self._last_refresh < self._refresh_interval:
            return
        try:
            async with session.get(
                self.URL,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status != 200:
                    return
                data = await r.json(content_type=None)
                entry = data.get("data", [{}])[0]
                self._value = int(entry.get("value", 50))
                self._label = entry.get("value_classification", "Neutral")
                self._last_refresh = now
                HEALTH.ok("Fear&Greed")
                emoji = "😱" if self._value < 25 else "😨" if self._value < 50 else "😏" if self._value < 75 else "🤑"
                _log(f"[FearGreed] {emoji} {self._value}/100 — {self._label}")
        except Exception as e:
            HEALTH.fail("Fear&Greed", e)
            _log(f"[FearGreed] ⚠️ {e}")

    @property
    def value(self) -> int:
        return self._value

    @property
    def label(self) -> str:
        return self._label

    def is_extreme_greed(self) -> bool:
        """سوق محموم جداً → تقليل حجم الصفقات"""
        return self._value >= 80

    def is_extreme_fear(self) -> bool:
        """خوف شديد → فرصة شراء بامتياز"""
        return self._value <= 20

    def position_size_multiplier(self) -> float:
        """
        مضاعف حجم الصفقة بناءً على المؤشر:
        Extreme Fear  (0-20)  → 1.3×  (فرصة ذهبية)
        Fear          (21-40) → 1.1×
        Neutral       (41-60) → 1.0×
        Greed         (61-79) → 0.85×
        Extreme Greed (80-100)→ 0.65× (خطر انعكاس)
        """
        v = self._value
        if v <= 20:   return 1.3
        if v <= 40:   return 1.1
        if v <= 60:   return 1.0
        if v <= 79:   return 0.85
        return 0.65


# ══════════════════════════════════════════════════════════════
# BTC TREND FILTER  (فلتر اتجاه السوق العام)
# ══════════════════════════════════════════════════════════════
class BTCTrendFilter:
    """
    يراقب حركة BTC كمؤشر للسوق الكلي:
    - إذا BTC انخفض > 3% خلال آخر ساعة → تجميد فتح صفقات جديدة
    - إذا BTC انخفض > 1.5% → تحذير + تقليل حجم
    - إذا BTC مستقر أو صاعد → السوق آمن
    يُحدَّث كل دقيقتين.
    """

    def __init__(self, ex: Executor):
        self.ex = ex
        self._change_1h: float  = 0.0
        self._change_4h: float  = 0.0
        self._regime_down: bool = False
        self._last_refresh: float = 0.0
        self._refresh_interval: float = 120.0  # دقيقتان

    def refresh(self):
        """يُحدِّث بيانات BTC من OHLCV (يُستدعى sync من thread executor)"""
        now = time.time()
        if now - self._last_refresh < self._refresh_interval:
            return
        try:
            df1h = self.ex.fetch_ohlcv("BTC/USDT", "1h", limit=5)
            if df1h is not None and len(df1h) >= 2:
                close_now  = float(df1h["close"].iloc[-1])
                close_prev = float(df1h["close"].iloc[-2])
                self._change_1h = (close_now - close_prev) / close_prev * 100

            df4h = self.ex.fetch_ohlcv("BTC/USDT", "4h", limit=3)
            if df4h is not None and len(df4h) >= 2:
                close_now  = float(df4h["close"].iloc[-1])
                close_prev = float(df4h["close"].iloc[-2])
                self._change_4h = (close_now - close_prev) / close_prev * 100

            try:
                d4 = self.ex.fetch_ohlcv("BTC/USDT", "4h", limit=60)
                d1 = self.ex.fetch_ohlcv("BTC/USDT", "1d", limit=30)
                down4 = down1 = False
                if d4 is not None and len(d4) >= 50:
                    down4 = float(d4["close"].iloc[-1]) < float(d4["close"].ewm(span=50, adjust=False).mean().iloc[-1])
                if d1 is not None and len(d1) >= 21:
                    down1 = float(d1["close"].iloc[-1]) < float(d1["close"].ewm(span=20, adjust=False).mean().iloc[-1])
                self._regime_down = down4 and down1
            except Exception:
                pass
            self._last_refresh = now
            if self._change_1h < -1.5:
                trend = "🔴 هابط" if self._change_1h < -3.0 else "🟠 تحذير"
                _log(f"[BTCFilter] {trend} BTC 1H={self._change_1h:+.2f}% 4H={self._change_4h:+.2f}%")
        except Exception as e:
            _log(f"[BTCFilter] ⚠️ {e}")

    @property
    def change_1h(self) -> float:
        return self._change_1h

    @property
    def change_4h(self) -> float:
        return self._change_4h

    def is_market_crashed(self) -> bool:
        """BTC انهار → أوقف كل الصفقات الجديدة"""
        return self._change_1h < -3.0

    def is_market_weak(self) -> bool:
        """BTC ضعيف → قلل الحجم"""
        return self._change_1h < -1.5

    def position_size_multiplier(self) -> float:
        """
        مضاعف حجم الصفقة بناءً على حركة BTC:
        BTC > +1%   → 1.1× (سوق صاعد)
        BTC -1%~+1% → 1.0× (طبيعي)
        BTC < -1.5% → 0.7× (تحذير)
        BTC < -3%   → 0.0× (تجميد كامل)
        """
        c = self._change_1h
        if c > 1.0:    m = 1.1
        elif c > -1.5: m = 1.0
        elif c > -3.0: m = 0.7
        else:          return 0.0  # تجميد كامل
        if self._regime_down:
            m *= 0.8   # BTC تحت متوسط 4H و1D = اتجاه هابط أكبر
        return m

    @property
    def regime_down(self) -> bool:
        return self._regime_down


# ══════════════════════════════════════════════════════════════
# SOURCE HEALTH — تنبيه تلجرام عند تعطل أي مصدر بيانات
# ══════════════════════════════════════════════════════════════
class SourceHealth:
    THRESHOLD = 3
    def __init__(self):
        self._fails: dict[str, int] = {}
        self._last_err: dict[str, str] = {}
        self._alerted: dict[str, float] = {}
        self._pending: list[str] = []

    def ok(self, name: str):
        if self._fails.get(name, 0) >= self.THRESHOLD and name in self._alerted:
            self._pending.append(f"✅ المصدر <b>{name}</b> عاد للعمل")
            self._alerted.pop(name, None)
        self._fails[name] = 0

    def fail(self, name: str, err: str = ""):
        self._fails[name] = self._fails.get(name, 0) + 1
        self._last_err[name] = str(err)[:80]
        if self._fails[name] >= self.THRESHOLD:
            last = self._alerted.get(name, 0)
            if time.time() - last > 3 * 3600:
                self._alerted[name] = time.time()
                self._pending.append(f"⚠️ المصدر <b>{name}</b> يفشل ({self._fails[name]} مرات متتالية): {self._last_err[name]}")

    async def flush(self, cfg):
        msgs, self._pending = self._pending, []
        for m in msgs:
            try:
                await tg_send(cfg.telegram_token, cfg.telegram_chat_id, "🩺 " + m, "source_health")
            except Exception:
                pass

HEALTH = SourceHealth()

def _cg_headers() -> dict:
    k = os.environ.get("COINGECKO_API_KEY", "")
    return {"x-cg-demo-api-key": k} if k else {}


# ══════════════════════════════════════════════════════════════
# DERIVATIVES DATA — تمويل وفائدة مفتوحة (Bybit ثم Binance احتياطاً)
# ══════════════════════════════════════════════════════════════
class DerivativesData:
    def __init__(self):
        self._data: dict[str, dict] = {}
        self._hist: dict[str, list] = {}
        self._last = 0.0
        self.source = "-"

    async def refresh(self, session):
        if time.time() - self._last < 300:
            return
        self._last = time.time()
        data = {}
        try:
            async with session.get("https://api.bybit.com/v5/market/tickers", params={"category": "linear"},
                                   timeout=aiohttp.ClientTimeout(total=12)) as r:
                if r.status != 200:
                    raise RuntimeError(f"Bybit status={r.status}")
                j = await r.json()
            for x in (j.get("result", {}) or {}).get("list", []) or []:
                sym = x.get("symbol", "")
                if not sym.endswith("USDT"):
                    continue
                base = sym[:-4]
                data[base] = {"funding": float(x.get("fundingRate") or 0),
                              "oi": float(x.get("openInterestValue") or 0)}
            self.source = "Bybit"
        except Exception as e1:
            try:
                async with session.get("https://fapi.binance.com/fapi/v1/premiumIndex",
                                       timeout=aiohttp.ClientTimeout(total=12)) as r:
                    if r.status != 200:
                        raise RuntimeError(f"Binance status={r.status}")
                    j = await r.json()
                for x in j:
                    sym = x.get("symbol", "")
                    if sym.endswith("USDT"):
                        data[sym[:-4]] = {"funding": float(x.get("lastFundingRate") or 0), "oi": 0.0}
                self.source = "Binance"
            except Exception as e2:
                HEALTH.fail("المشتقات (Bybit/Binance)", f"{str(e1)[:40]} | {str(e2)[:40]}")
                _log(f"[Derivs] ❌ Bybit: {str(e1)[:60]} | Binance: {str(e2)[:60]}")
                return
        HEALTH.ok("المشتقات (Bybit/Binance)")
        now = time.time()
        for b, d in data.items():
            if d["oi"] > 0:
                h = self._hist.setdefault(b, [])
                h.append((now, d["oi"]))
                self._hist[b] = [p for p in h if now - p[0] <= 4200]
        self._data = data
        hot = sorted(data.items(), key=lambda kv: -kv[1]["funding"])[:3]
        _log(f"[Derivs] 📊 {self.source}: {len(data)} عقد | أعلى تمويل: " +
             ", ".join(f"{b}={d['funding']*100:.3f}%" for b, d in hot))

    def funding(self, symbol: str) -> float:
        return self._data.get(symbol.split("/")[0].upper(), {}).get("funding", 0.0)

    def oi_change_1h(self, symbol: str) -> float:
        h = self._hist.get(symbol.split("/")[0].upper(), [])
        if len(h) < 3 or h[0][1] <= 0:
            return 0.0
        return (h[-1][1] - h[0][1]) / h[0][1] * 100


# ══════════════════════════════════════════════════════════════
# DEXSCREENER — عملات رائجة على DEX (كشف مبكر)
# ══════════════════════════════════════════════════════════════
class SnapshotScanner:
    """S7 — كاشف الانفجار المبكر: لقطات أسعار MEXC كل دقيقة ومقارنتها بلقطة قبل 5 و15 دقيقة.
    يلتقط ارتفاع السعر + قفزة حجم التداول خلال دقائق، قبل أن تظهر في شموع الساعة."""
    _STABLES = {"USDC","USDT","BUSD","TUSD","FDUSD","DAI","USD1","USDP","USDS"}
    _BANNED  = {"PNIC","GROK","MONTRA"}

    def __init__(self):
        self.snaps = []   # [(ts, {sym: (last, quoteVol24h, pct24)})]

    def update(self, tickers: dict):
        now = time.time()
        d = {}
        for sym, t in (tickers or {}).items():
            if not sym.endswith("/USDT") or not sym.isascii():
                continue
            try:
                last = float(t.get("last") or 0)
                qv   = float(t.get("quoteVolume") or 0)
                pct  = float(t.get("percentage") or 0)
            except Exception:
                continue
            if last > 0 and qv > 0:
                d[sym] = (last, qv, pct)
        if d:
            self.snaps.append((now, d))
        cutoff = now - 2400
        self.snaps = [x for x in self.snaps if x[0] >= cutoff]

    def _near(self, age: float, tol: float):
        if len(self.snaps) < 2:
            return None
        now = self.snaps[-1][0]
        best = None
        for ts, d in self.snaps[:-1]:
            diff = abs((now - ts) - age)
            if diff <= tol and (best is None or diff < best[0]):
                best = (diff, d)
        return best[1] if best else None

    def candidates(self) -> list:
        s15 = self._near(900, 150)
        if not s15:
            return []
        s5 = self._near(300, 90)
        now_d = self.snaps[-1][1]
        min15  = float(os.environ.get("S7_MIN_CHG_15M", "2.0"))
        max15  = float(os.environ.get("S7_MAX_CHG_15M", "12.0"))
        min5   = float(os.environ.get("S7_MIN_CHG_5M", "0.4"))
        mult   = float(os.environ.get("S7_MIN_VOL_MULT", "4.0"))
        max24  = float(os.environ.get("S7_MAX_24H_PCT", "25.0"))
        min_qv = float(os.environ.get("S7_MIN_QV_USD", "300000"))
        out = []
        for sym, (px, qv, pct24) in now_d.items():
            base = sym[:-5]
            if base in self._STABLES or base in self._BANNED:
                continue
            if base.endswith(("3L", "3S", "5L", "5S", "UP", "DOWN")):
                continue
            if qv < min_qv or pct24 > max24:
                continue
            old = s15.get(sym)
            if not old or old[0] <= 0:
                continue
            chg15 = (px / old[0] - 1) * 100
            if chg15 < min15 or chg15 > max15:
                continue
            if s5:
                o5 = s5.get(sym)
                if o5 and o5[0] > 0 and (px / o5[0] - 1) * 100 < min5:
                    continue   # الحركة تباطأت — لا نلحق بها
            base15 = qv / 96.0                      # متوسط حجم 15 دقيقة خلال 24h
            ratio = max(0.0, qv - old[1]) / base15 if base15 > 0 else 0.0
            if ratio < mult:
                continue
            out.append({"symbol": sym, "chg15": chg15, "ratio": ratio, "qv": qv,
                        "score": chg15 * min(ratio, 10.0)})
        out.sort(key=lambda x: x["score"], reverse=True)
        return out


class DexScreenerTrending:
    BASE = "https://api.dexscreener.com"
    def __init__(self):
        self._symbols: set = set()
        self._last = 0.0

    async def refresh(self, session):
        if os.environ.get("DEXSCREENER_ENABLED", "true").lower() != "true":
            return
        if time.time() - self._last < 600:
            return
        self._last = time.time()
        try:
            async with session.get(f"{self.BASE}/token-boosts/top/v1",
                                   timeout=aiohttp.ClientTimeout(total=12)) as r:
                if r.status != 200:
                    raise RuntimeError(f"status={r.status}")
                boosts = await r.json()
            by_chain: dict[str, list] = {}
            for b in (boosts if isinstance(boosts, list) else [])[:40]:
                if b.get("chainId") and b.get("tokenAddress"):
                    by_chain.setdefault(b["chainId"], []).append(b["tokenAddress"])
            found = set()
            for chain, addrs in by_chain.items():
                addrs = addrs[:30]
                async with session.get(f"{self.BASE}/tokens/v1/{chain}/{','.join(addrs)}",
                                       timeout=aiohttp.ClientTimeout(total=12)) as r2:
                    if r2.status != 200:
                        continue
                    pairs = await r2.json()
                for p in pairs if isinstance(pairs, list) else []:
                    sym = ((p.get("baseToken") or {}).get("symbol") or "").upper()
                    liq = float((p.get("liquidity") or {}).get("usd") or 0)
                    h1 = float((p.get("priceChange") or {}).get("h1") or 0)
                    if sym and liq >= 50_000 and h1 >= 2.0:
                        found.add(sym)
                await asyncio.sleep(1.0)
            self._symbols = found
            HEALTH.ok("DexScreener")
            _log(f"[DexScreener] 🔥 {len(found)} عملة رائجة على DEX" + (f": {', '.join(sorted(found)[:6])}" if found else ""))
        except Exception as e:
            HEALTH.fail("DexScreener", e)
            _log(f"[DexScreener] ⚠️ {e}")

    def symbols(self) -> set:
        return self._symbols


# ══════════════════════════════════════════════════════════════
# STABLECOIN FLOW (DefiLlama) — تدفق السيولة للسوق
# ══════════════════════════════════════════════════════════════
class StablecoinFlow:
    URL = "https://stablecoins.llama.fi/stablecoincharts/all"
    def __init__(self):
        self.change_7d = 0.0
        self._last = 0.0

    async def refresh(self, session):
        if time.time() - self._last < 3 * 3600:
            return
        self._last = time.time()
        try:
            async with session.get(self.URL, timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    raise RuntimeError(f"status={r.status}")
                j = await r.json()
            tot = [float((x.get("totalCirculatingUSD") or {}).get("peggedUSD") or 0) for x in j[-9:]]
            if len(tot) >= 8 and tot[-8] > 0:
                self.change_7d = (tot[-1] - tot[-8]) / tot[-8] * 100
            HEALTH.ok("DefiLlama")
            _log(f"[Stablecoins] 💵 تغير المعروض 7 أيام: {self.change_7d:+.2f}%")
        except Exception as e:
            HEALTH.fail("DefiLlama", e)
            _log(f"[Stablecoins] ⚠️ {e}")

    def size_multiplier(self) -> float:
        return 0.9 if self.change_7d < -1.0 else 1.0


# ══════════════════════════════════════════════════════════════
# EVENT FILTER — فك القفل / الإلغاء / الحرق (CoinMarketCal)
# ══════════════════════════════════════════════════════════════
class EventFilter:
    """يمنع الدخول في عملات لديها حدث سلبي خلال 48 ساعة (فك قفل/إلغاء إدراج).
    يتطلب COINMARKETCAL_API_KEY (مجاني). بدونه يبقى معطلاً بلا أثر."""
    URL = "https://api.coinmarketcal.com/v2/events"
    KEYWORDS = ("unlock", "delist", "vesting", "token release", "removal")

    def __init__(self):
        self._blocked: dict[str, str] = {}
        self._last = 0.0
        self._logged_sample = False

    async def refresh(self, session):
        key = os.environ.get("COINMARKETCAL_API_KEY", "")
        if not key or time.time() - self._last < 3600:
            return
        self._last = time.time()
        try:
            async with session.get(self.URL, params={"limit": 100},
                                   headers={"x-api-key": key, "Accept": "application/json"},
                                   timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    HEALTH.fail("CoinMarketCal", f"status={r.status}")
                    _log(f"[Events] ⚠️ status={r.status} {(await r.text())[:120]}")
                    return
                data = await r.json()
            items = data if isinstance(data, list) else (
                data.get("data") or data.get("events") or data.get("body") or data.get("items") or [])
            if not self._logged_sample and items:
                self._logged_sample = True
                _log(f"[Events] 🔎 عينة: مفاتيح={list(items[0].keys())[:12]}")
            now = datetime.datetime.utcnow()
            blocked = {}
            for ev in items:
                t = ev.get("title")
                title = (t.get("en") if isinstance(t, dict) else t) or ""
                title = str(title).lower()
                cats = " ".join(str((c.get("name") if isinstance(c, dict) else c) or "")
                                for c in (ev.get("categories") or [])).lower()
                if not any(k in title + " " + cats for k in self.KEYWORDS):
                    continue
                # التاريخ: نتجاهل ما هو بعد 48 ساعة أو قبل أمس
                d = ev.get("date") or ev.get("dateEvent") or ev.get("date_event")
                if d:
                    try:
                        dt = datetime.datetime.fromisoformat(str(d).replace("Z", "+00:00")).replace(tzinfo=None)
                        if dt > now + datetime.timedelta(hours=48) or dt < now - datetime.timedelta(hours=24):
                            continue
                    except Exception:
                        pass
                for c in ev.get("coins", []) or []:
                    sym = str((c.get("symbol") or c.get("ticker") or "") if isinstance(c, dict) else c).upper()
                    if sym:
                        blocked[sym] = title[:60]
            self._blocked = blocked
            HEALTH.ok("CoinMarketCal")
            _log(f"[Events] 🗓 فُحص {len(items)} حدث — {len(blocked)} عملة عليها حدث سلبي قريب")
        except Exception as e:
            _log(f"[Events] ⚠️ {e}")

    def reason(self, symbol: str) -> str:
        return self._blocked.get(symbol.split("/")[0].upper(), "")


# ══════════════════════════════════════════════════════════════
# OPEN INTEREST MONITOR  (MEXC Futures — مجاني)
# ══════════════════════════════════════════════════════════════
class OpenInterestMonitor:
    """
    يراقب Open Interest من MEXC Futures لتأكيد الزخم:
    - OI يرتفع + سعر يرتفع  → زخم حقيقي ✅ (boost)
    - OI يرتفع + سعر ثابت   → ضغط محتمل ⚠️ (تحذير)
    - OI ينخفض               → تراجع الاهتمام (محايد)
    يُحدَّث كل 5 دقائق.
    """
    OI_URL = "https://contract.mexc.com/api/v1/contract/open_interest/{symbol}"

    def __init__(self):
        self._cache: dict[str, dict] = {}  # symbol → {oi, timestamp}
        self._prev:  dict[str, float] = {}  # symbol → oi_prev
        self._refresh_interval = 300.0  # 5 دقائق

    async def refresh_symbol(self, session: aiohttp.ClientSession, symbol: str) -> Optional[float]:
        """يُحدِّث OI لعملة محددة ويُعيد نسبة التغيير%"""
        mx_sym = symbol.replace("/USDT", "_USDT")
        now = time.time()
        cached = self._cache.get(symbol)
        if cached and now - cached["ts"] < self._refresh_interval:
            return cached.get("change_pct")
        try:
            url = self.OI_URL.format(symbol=mx_sym)
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status != 200:
                    return None
                data = await r.json()
                oi_now = float(data.get("data", {}).get("openInterest", 0) or 0)
                if oi_now <= 0:
                    return None
                oi_prev = self._prev.get(symbol, oi_now)
                change_pct = (oi_now - oi_prev) / oi_prev * 100 if oi_prev > 0 else 0.0
                self._prev[symbol]  = oi_now
                self._cache[symbol] = {"oi": oi_now, "change_pct": change_pct, "ts": now}
                return change_pct
        except Exception:
            return None

    def get_signal(self, symbol: str, price_change_pct: float) -> str:
        """
        يُعيد:
         'boost'   — OI↑ + Price↑  (زخم حقيقي)
         'warning' — OI↑ + Price↓  (احتمال liquidation)
         'neutral' — غير كافٍ للحكم
        """
        cached = self._cache.get(symbol)
        if not cached:
            return "neutral"
        oi_chg = cached.get("change_pct", 0.0)
        if oi_chg > 5.0 and price_change_pct > 1.0:
            return "boost"
        if oi_chg > 5.0 and price_change_pct < -1.0:
            return "warning"
        return "neutral"


# ══════════════════════════════════════════════════════════════
# STRATEGY ENGINE
# ══════════════════════════════════════════════════════════════
class StrategyEngine:
    def __init__(self, cfg: Config, ex: Executor):
        self.cfg = cfg
        self.ex  = ex

    # ─── S1: RSI Bounce ───────────────────────────────────────
    def check_s1(self, symbol: str) -> Optional[dict]:
        if not self.cfg.s1_enabled:
            return None
        df4h = self.ex.fetch_ohlcv(symbol, "4h", limit=50)
        if df4h is None or len(df4h) < 20:
            return None
        rsi_now  = calc_rsi(df4h["close"])
        rsi_prev = calc_rsi(df4h["close"].iloc[:-1]) if len(df4h) > 15 else rsi_now
        if not (rsi_prev <= self.cfg.s1_rsi_oversold and rsi_now >= self.cfg.s1_rsi_bounce):
            return None
        price     = float(df4h["close"].iloc[-1])
        vol       = float(df4h["vol"].iloc[-1])
        vol_avg   = float(df4h["vol"].iloc[-20:].mean())
        vol_ratio = vol / vol_avg if vol_avg > 0 else 0
        # فلتر الحجم: نرفض إذا كان حجم التداول أقل من 50% من المتوسط
        if vol_ratio < 0.5:
            _log(f"[S1] {symbol} حجم ضعيف جداً vol×{vol_ratio:.2f} — تخطي")
            return None
        return {"strategy": "S1", "rsi": rsi_now, "gain_pct": 0, "vol_ratio": vol_ratio, "price": price}

    # ─── S2: Momentum ─────────────────────────────────────────
    def check_s2(self, symbol: str) -> Optional[dict]:
        if not self.cfg.s2_enabled:
            return None
        df1h = self.ex.fetch_ohlcv(symbol, "1h", limit=30)
        if df1h is None or len(df1h) < 15:
            return None
        rsi = calc_rsi(df1h["close"])
        if not (self.cfg.s2_rsi_min <= rsi <= self.cfg.s2_rsi_max):
            return None
        vol       = float(df1h["vol"].iloc[-1])
        vol_avg   = float(df1h["vol"].iloc[-20:].mean())
        vol_ratio = vol / vol_avg if vol_avg > 0 else 0
        if vol_ratio < self.cfg.s2_vol_ratio:
            return None
        ema9  = calc_ema(df1h["close"], 9)
        ema21 = calc_ema(df1h["close"], 21)
        if ema9 <= ema21 * 0.99:
            return None
        price = float(df1h["close"].iloc[-1])
        return {"strategy": "S2", "rsi": rsi, "gain_pct": 0, "vol_ratio": vol_ratio, "price": price}

    # ─── S3: Rocket Detector ──────────────────────────────────
    def check_s3(self, symbol: str) -> Optional[dict]:
        if not self.cfg.s3_enabled:
            return None

        # شرط D: SAFE_COINS — عتبة مخففة جداً (1H gain >= 1%) لضمان وجود صفقة دائماً
        _SAFE = {s.replace("/USDT","") for s in self.ex.SAFE_COINS}
        base = symbol.replace("/USDT","")
        is_safe = base in _SAFE

        # شرط C/D: سريع من الـ tickers المُخزنة
        try:
            cached = self.ex._tickers_cache or {}
            t = cached.get(symbol, {})
            if t:
                gain_24h = float(t.get("percentage") or t.get("change") or 0)
                price_c  = float(t.get("last") or t.get("close") or 0)
                vol_usd  = float(t.get("quoteVolume") or 0)

                # شرط D: SAFE_COINS — gain إيجابي (>3%) + حجم كافٍ $2M+
                # رفعنا العتبة من 0.5% إلى 3% لتقليل الصفقات الضعيفة
                _cached_vol_ratio = 1.0
                try:
                    if vol_usd < 500_000:
                        _cached_vol_ratio = 0.3  # حجم ضعيف جداً
                    elif vol_usd < 2_000_000:
                        _cached_vol_ratio = 0.6  # حجم متوسط
                except Exception:
                    pass
                _safe_cap = float(os.environ.get("S3_SAFE_MAX_24H", "8"))
                if is_safe and gain_24h > _safe_cap:
                    _log(f"[S3🛡️] {symbol} SAFE 24H={gain_24h:.1f}% > {_safe_cap:.0f}% — مطاردة، تخطي")
                    return None
                if is_safe and gain_24h >= 3.0 and price_c > 0 and vol_usd >= 2_000_000 and _cached_vol_ratio >= 0.6:
                    _log(f"[S3🛡️] {symbol} SAFE 24H={gain_24h:.1f}% vol=${vol_usd/1e6:.1f}M — safe fast-track!")
                    return {"strategy": "S3", "rsi": 50, "gain_pct": gain_24h,
                            "vol_ratio": _cached_vol_ratio, "price": price_c, "trigger": "SAFE_24H"}

                # شرط C: altcoins — gain >= 10% + حجم لا يقل عن $1M
                threshold = 10.0
                if gain_24h >= threshold:
                    min_vol = max(self.cfg.min_volume_usd, 1_000_000)  # حد أدنى $1M للـ altcoins
                    if price_c > 0 and vol_usd >= min_vol:
                        _log(f"[S3🚀] {symbol} 24H={gain_24h:.1f}% vol=${vol_usd/1e6:.1f}M — fast-track!")
                        return {"strategy": "S3", "rsi": 50, "gain_pct": gain_24h,
                                "vol_ratio": 1.5, "price": price_c, "trigger": "24H"}
        except Exception:
            pass

        df1h = self.ex.fetch_ohlcv(symbol, "1h", limit=24)
        if df1h is None or len(df1h) < 5:
            return None

        price     = float(df1h["close"].iloc[-1])
        prev_1h   = float(df1h["close"].iloc[-2])
        gain_1h   = (price - prev_1h) / prev_1h * 100

        vol_1h    = float(df1h["vol"].iloc[-1])
        vol_avg1h = float(df1h["vol"].iloc[-20:].mean())
        vol_ratio = vol_1h / vol_avg1h if vol_avg1h > 0 else 0

        rsi = calc_rsi(df1h["close"])
        if rsi > self.cfg.s3_rsi_max:
            return None

        # MACD على 1H — فلتر إضافي: نرفض إذا كان الزخم هابطاً بوضوح
        macd_l3, macd_s3, macd_h3 = calc_macd(df1h["close"])
        macd_bearish = macd_h3 < 0  # جميع العملات تخضع لفلتر MACD بما فيها SAFE_COINS

        # Stochastic RSI — مؤشر إضافي للتشبع
        stoch_k, stoch_d = calc_stoch_rsi(df1h["close"])
        stoch_overbought = stoch_k > 85  # جميع العملات تخضع لفلتر StochRSI

        # VWAP — السعر يجب أن يكون فوق أو قريب من VWAP
        vwap_1h = calc_vwap(df1h)
        vwap_below = (price < vwap_1h * 0.985)  # جميع العملات: أكثر من 1.5% تحت VWAP → ضعيف

        # شرط A: ارتفاع سريع في ساعة
        # للـ SAFE_COINS: عتبة مخففة (1%) لكن لا نزال نشترط حجم ≥ 0.5x
        # للـ altcoins: gain >= s3_gain_1h_min مع vol_ratio
        vol_ok_1h   = vol_ratio >= self.cfg.s3_vol_spike
        strong_gain = gain_1h >= (self.cfg.s3_gain_1h_min + 2.0)  # 5%
        gain_min = self.cfg.s3_gain_1h_min  # نفس العتبة للجميع — لا استثناء لـ SAFE_COINS
        vol_ok_safe = (vol_ok_1h or strong_gain) and vol_ratio >= self.cfg.s3_min_vol_ratio
        if gain_1h >= gain_min and vol_ok_safe:
            if macd_bearish:
                _log(f"[S3] {symbol} MACD هابط (hist={macd_h3:.4f}) — تخطي")
                return None
            if stoch_overbought:
                _log(f"[S3] {symbol} StochRSI متشبع (K={stoch_k:.0f}) — تخطي")
                return None
            if vwap_below:
                _log(f"[S3] {symbol} السعر تحت VWAP — ترند هابط، تخطي")
                return None
            _log(f"[S3] ✅ {symbol} 1H gain={gain_1h:.1f}% vol={vol_ratio:.1f}x RSI={rsi:.0f} "
                 f"MACD={macd_h3:.4f} StochK={stoch_k:.0f} VWAP={'✅' if not vwap_below else '❌'}")
            return {"strategy": "S3", "rsi": rsi, "gain_pct": gain_1h,
                    "vol_ratio": vol_ratio, "price": price, "trigger": "1H"}

        # شرط B: ارتفاع في 4H
        df4h = self.ex.fetch_ohlcv(symbol, "4h", limit=10)
        if df4h is not None and len(df4h) >= 3:
            prev_4h   = float(df4h["close"].iloc[-2])
            gain_4h   = (price - prev_4h) / prev_4h * 100
            vol_4h    = float(df4h["vol"].iloc[-1])
            vol_avg4h = float(df4h["vol"].iloc[-8:].mean())
            vr4h      = vol_4h / vol_avg4h if vol_avg4h > 0 else 0
            strong_4h = gain_4h >= (self.cfg.s3_gain_4h_min + 3.0)  # 10%
            if gain_4h >= self.cfg.s3_gain_4h_min and (vr4h >= self.cfg.s3_vol_spike or strong_4h) and vr4h >= self.cfg.s3_min_vol_ratio:
                _log(f"[S3] ✅ {symbol} 4H gain={gain_4h:.1f}% vol={vr4h:.1f}x RSI={rsi:.0f}")
                return {"strategy": "S3", "rsi": rsi, "gain_pct": gain_4h,
                        "vol_ratio": vr4h, "price": price, "trigger": "4H"}
        return None

    # ─── S4: Early Accumulation (تنبؤي 🔮) ───────────────────
    def check_s4(self, symbol: str) -> Optional[dict]:
        """
        يكتشف التراكم المبكر قبل الارتفاع:
        - Volume spike × 3 أو أكثر في الـ 15 دقيقة الأخيرة
        - RSI في منطقة محايدة (35-55) ← لم يتشبع ولم يتأخر
        - السعر لم يرتفع أكثر من 2% ← الأذكى يدخل أول
        """
        if not self.cfg.s4_enabled:
            return None
        try:
            df15 = self.ex.fetch_ohlcv(symbol, "15m", limit=50)
            if df15 is None or len(df15) < 20:
                return None

            price     = float(df15["close"].iloc[-1])
            vol_now   = float(df15["vol"].iloc[-1])
            vol_avg   = float(df15["vol"].iloc[-20:-1].mean())  # متوسط 19 شمعة سابقة
            if vol_avg <= 0:
                return None

            vol_ratio = vol_now / vol_avg

            # شرط 1: spike حجم قوي في الـ 15m
            if vol_ratio < self.cfg.s4_vol_spike_15m:
                return None

            # شرط 2: RSI في منطقة صحية (لم يتشبع بعد)
            rsi = calc_rsi(df15["close"])
            if not (self.cfg.s4_rsi_min <= rsi <= self.cfg.s4_rsi_max):
                return None

            # شرط 3: السعر لم يرتفع كثيراً بعد (نحن قبل الحركة)
            prev_close = float(df15["close"].iloc[-3])  # قبل 3 شموع (45 دقيقة)
            price_move = (price - prev_close) / prev_close * 100 if prev_close > 0 else 99
            if price_move > self.cfg.s4_price_stable_pct:
                return None  # تأخرنا، السعر ارتفع مسبقاً

            # شرط 4: حجم تداول يومي كافٍ
            try:
                cached = self.ex._tickers_cache or {}
                t = cached.get(symbol, {})
                vol_usd = float(t.get("quoteVolume") or 0)
                if vol_usd < self.cfg.s4_min_vol_usd:
                    return None
            except Exception:
                pass

            # شرط 5: EMA صاعد (ترند إيجابي)
            ema9  = calc_ema(df15["close"], 9)
            ema21 = calc_ema(df15["close"], 21)
            if ema9 < ema21 * 0.998:  # EMA9 يجب أن يكون فوق EMA21
                return None

            _log(f"[S4🔮] {symbol} تراكم مبكر! vol×{vol_ratio:.1f} RSI={rsi:.0f} move={price_move:.1f}%")
            return {
                "strategy": "S4",
                "rsi": rsi,
                "gain_pct": price_move,
                "vol_ratio": vol_ratio,
                "price": price,
                "trigger": "early_accumulation",
            }
        except Exception as e:
            _log(f"[S4] ⚠️ {symbol}: {e}")
            return None

    def check_s6_early(self, symbol: str, change_1h: float = 0.0) -> Optional[dict]:
        """
        S6 — Early Mover (شموع 5 دقائق):
        للعملات التي ارتفعت 2%+ في ساعة — نفحص الزخم على 5m بدل 15m.
        RSI أكثر مرونة (حتى 75) لأننا ندخل مبكراً.
        """
        try:
            df5 = self.ex.fetch_ohlcv(symbol, "5m", limit=30)
            if df5 is None or len(df5) < 10:
                return None
            price = float(df5["close"].iloc[-1])
            if price <= 0:
                return None
            rsi = calc_rsi(df5["close"])
            _s6_rsi = float(os.environ.get("S6_MAX_RSI", "65"))
            if rsi > _s6_rsi:
                _log(f"[S6] {symbol} RSI={rsi:.0f} > {_s6_rsi:.0f} — تخطي")
                return None
            _s6_gain = float(os.environ.get("S6_MIN_GAIN_1H", "4.0"))
            if change_1h < _s6_gain:
                _log(f"[S6] {symbol} ارتفاع 1h={change_1h:.1f}% < {_s6_gain:.1f}% — ضعيف، تخطي")
                return None
            # السعر يرتفع في آخر شمعتين على الأقل
            last4 = df5["close"].iloc[-4:].values
            if last4[-1] < last4[-2]:
                _log(f"[S6] {symbol} ارتداد في آخر شمعة — تخطي")
                return None
            vol_now = float(df5["vol"].iloc[-1])
            vol_avg = float(df5["vol"].iloc[-10:-1].mean()) if len(df5) >= 10 else 0
            vol_ratio = vol_now / vol_avg if vol_avg > 0 else 1.0
            # S6 أقل صرامة على الحجم (1.0+) لأن الحركة مبكرة
            _s6_vol = float(os.environ.get("S6_MIN_VOL_RATIO", "2.0"))
            if vol_ratio < _s6_vol:
                _log(f"[S6] {symbol} حجم vol×{vol_ratio:.1f} < ×{_s6_vol:.1f} — تخطي")
                return None
            # MACD على 5m — نرفض فقط إذا كان الهبوط حاداً (hist < -0.001)
            macd_l, macd_s, macd_h = calc_macd(df5["close"])
            if macd_h < -0.001:
                _log(f"[S6] {symbol} MACD هابط حاد (hist={macd_h:.5f}) — تخطي")
                return None
            _log(f"[S6🔭] {symbol} +{change_1h:.1f}%/1h RSI={rsi:.0f} vol×{vol_ratio:.1f} MACD={macd_h:.5f} — إشارة مبكرة!")
            return {
                "strategy": "S6",
                "rsi": rsi,
                "rsi_15m": rsi,
                "rsi_1h": rsi,
                "gain_pct": change_1h,
                "vol_ratio": vol_ratio,
                "price": price,
                "trigger": "early_mover_1h",
                "score": 65,
            }
        except Exception as e:
            _log(f"[S6] ⚠️ {symbol}: {e}")
            return None

    def check_s7(self, symbol: str, chg15: float = 0.0, ratio: float = 0.0) -> Optional[dict]:
        """S7 — انفجار مبكر مكتشف بلقطات الأسعار (دقائق من بدايته). تأكيد خفيف على شموع 5m."""
        try:
            df5 = self.ex.fetch_ohlcv(symbol, "5m", limit=30)
            if df5 is None or len(df5) < 10:
                return None
            c = df5["close"]
            price = float(c.iloc[-1])
            if price <= 0:
                return None
            rsi = calc_rsi(c)
            max_rsi = float(os.environ.get("S7_MAX_RSI", "70"))
            if rsi > max_rsi:
                _log(f"[S7] {symbol} RSI={rsi:.0f} > {max_rsi:.0f} — تخطي")
                return None
            if float(c.iloc[-1]) < float(c.iloc[-2]) * 0.997:
                _log(f"[S7] {symbol} آخر شمعة تراجعت — تخطي")
                return None
            _log(f"[S7⚡] {symbol} +{chg15:.1f}%/15د حجم×{ratio:.1f} RSI={rsi:.0f} — انفجار مبكر!")
            return {
                "strategy": "S7", "rsi": rsi, "rsi_15m": rsi, "rsi_1h": rsi,
                "gain_pct": chg15, "vol_ratio": ratio, "price": price,
                "trigger": "snapshot_surge", "score": 60,
            }
        except Exception as e:
            _log(f"[S7] ⚠️ {symbol}: {e}")
            return None

    def check_s5(self, symbol: str, change_pct: float = 0.0) -> Optional[dict]:
        """
        S5 — Top Gainers Momentum (من Binance):
        العملة ارتفعت 5%+ خلال 24h مع حجم قوي.
        فلاتر مخففة: نقبل RSI حتى 75 (الزخم لا يزال قوياً).
        نتحقق فقط من: عدم التشبع الشديد + الحجم + عدم الارتداد.
        """
        try:
            df15 = self.ex.fetch_ohlcv(symbol, "15m", limit=30)
            if df15 is None or len(df15) < 10:
                return None

            price = float(df15["close"].iloc[-1])
            if price <= 0:
                return None

            rsi = calc_rsi(df15["close"])

            # S5: نقبل RSI حتى 72 (momentum لكن ليس متشبعاً)
            if rsi > 72:
                _log(f"[S5] {symbol} RSI={rsi:.0f} متشبع — تخطي")
                return None

            # تحقق من أن السعر لا يزال يرتفع (ليس في ارتداد)
            last3_closes = df15["close"].iloc[-3:].values
            if last3_closes[-1] < last3_closes[0]:
                _log(f"[S5] {symbol} سعر منخفض آخر 3 شموع — ارتداد، تخطي")
                return None

            # حجم كافٍ في آخر شمعة — يجب أن يكون أعلى من المتوسط بمرتين على الأقل
            vol_now = float(df15["vol"].iloc[-1])
            vol_avg = float(df15["vol"].iloc[-10:-1].mean()) if len(df15) >= 10 else 0
            vol_ratio = vol_now / vol_avg if vol_avg > 0 else 1.0
            if vol_ratio < 1.2:
                _log(f"[S5] {symbol} حجم ضعيف vol×{vol_ratio:.1f} — تخطي")
                return None

            # MACD — تحقق من الزخم (histogram > 0 = صاعد)
            macd_l, macd_s, macd_h = calc_macd(df15["close"])
            if macd_h < 0:
                _log(f"[S5] {symbol} MACD هابط (hist={macd_h:.4f}) — تخطي")
                return None

            # Bollinger Bands — تحقق من التشبع (السعر لا يكون فوق 90% من النطاق)
            bb_upper, bb_mid, bb_lower = calc_bollinger(df15["close"])
            bb_width = bb_upper - bb_lower
            bb_pct_b = (price - bb_lower) / bb_width if bb_width > 0 else 0.5
            if bb_pct_b > 0.92:  # السعر فوق 92% من Bollinger → متشبع جداً
                _log(f"[S5] {symbol} Bollinger %B={bb_pct_b:.2f} متشبع — تخطي")
                return None

            # VWAP — السعر يجب أن يكون فوق VWAP (تأكيد صعودي)
            vwap = calc_vwap(df15)
            vwap_ok = price >= vwap * 0.998 if vwap > 0 else True  # نقبل حتى 0.2% تحت VWAP

            _log(f"[S5🚀] {symbol} +{change_pct:.1f}%/24h RSI={rsi:.0f} vol×{vol_ratio:.1f} "
                 f"MACD✅ BB%={bb_pct_b:.2f} VWAP={'✅' if vwap_ok else '⚠️'} — إشارة!")
            score = 70 + (5 if vwap_ok else 0)  # مكافأة إضافية إذا السعر فوق VWAP
            return {
                "strategy": "S5",
                "rsi": rsi,
                "rsi_15m": rsi,
                "rsi_1h": rsi,
                "gain_pct": change_pct,
                "vol_ratio": vol_ratio,
                "price": price,
                "trigger": "top_gainer_momentum",
                "score": score,
                "bb_pct_b": round(bb_pct_b, 2),
                "vwap_ok": vwap_ok,
            }
        except Exception as e:
            _log(f"[S5] ⚠️ {symbol}: {e}")
            return None

    # ─── New Listing Strategy ─────────────────────────────────
    def check_new_listing(self, symbol: str, cfg: Config) -> Optional[dict]:
        """استراتيجية خاصة للعملات الجديدة — دخول فوري مع SL ضيق"""
        try:
            price = self.ex.live_price(symbol)
            if price <= 0:
                return None
            # فحص أن هناك حجم تداول فعلي
            ticker = self.ex.exchange.fetch_ticker(symbol)
            vol_usd = float(ticker.get("quoteVolume") or 0)
            if vol_usd < 10000:  # حجم أدنى $10K للعملة الجديدة
                return None
            return {
                "strategy": "NEW_LISTING",
                "rsi": 50, "gain_pct": 0, "vol_ratio": 1.0,
                "price": price, "trigger": "new_listing",
            }
        except Exception:
            return None

    def _calc_atr(self, symbol: str, tf: str = "1h", limit: int = 14) -> float:
        """حساب ATR (متوسط التذبذب الحقيقي) لتحديد المسافة المثلى للأهداف"""
        try:
            df = self.ex.fetch_ohlcv(symbol, tf, limit=limit + 1)
            if df is None or len(df) < 5:
                return 0.0
            hi = df["high"].values
            lo = df["low"].values
            cl = df["close"].values
            tr = [max(hi[i] - lo[i],
                      abs(hi[i] - cl[i-1]),
                      abs(lo[i] - cl[i-1]))
                  for i in range(1, len(df))]
            atr = sum(tr[-14:]) / min(14, len(tr))
            atr_pct = (atr / cl[-1]) * 100
            return round(atr_pct, 3)
        except Exception as e:
            _log(f"[ATR] ⚠️ {symbol}: {e}")
            return 0.0

    def _calc_support_resistance(self, symbol: str) -> tuple[float, float]:
        """أقرب دعم ومقاومة من بيانات 4H"""
        try:
            df = self.ex.fetch_ohlcv(symbol, "4h", limit=24)
            if df is None or len(df) < 5:
                return 0.0, 0.0
            price = df["close"].iloc[-1]
            lows  = df["low"].values
            highs = df["high"].values
            # أقرب دعم (أعلى قاع تحت السعر الحالي)
            supports = sorted([l for l in lows if l < price], reverse=True)
            support  = supports[0] if supports else price * 0.97
            # أقرب مقاومة (أدنى قمة فوق السعر الحالي)
            resists  = sorted([h for h in highs if h > price])
            resist   = resists[0] if resists else price * 1.05
            return support, resist
        except Exception as e:
            _log(f"[S/R] ⚠️ {symbol}: {e}")
            return 0.0, 0.0

    def calc_targets(self, signal: dict) -> dict:
        price  = signal["price"]
        s      = signal["strategy"]
        symbol = signal.get("symbol", "")
        gain   = signal.get("gain_pct", 0)
        vol_r  = signal.get("vol_ratio", 1.0)

        # ── حساب ATR ديناميكي ──────────────────────────────────
        atr_pct = 0.0
        support, resist = 0.0, 0.0
        if symbol:
            atr_pct = self._calc_atr(symbol, "1h", 14)
            support, resist = self._calc_support_resistance(symbol)

        # fallback إذا فشل ATR
        if atr_pct <= 0:
            atr_pct = 2.5

        # ── SL ديناميكي: 1.2× ATR تحت الدخول (لا يقل عن 1.5% ولا يزيد عن 6%) ──
        sl_pct = max(float(os.environ.get('SL_MIN_PCT','2.5')), min(6.0, atr_pct * 1.2))
        # إذا كان هناك دعم قريب وأقرب من ATR → استخدمه
        if support > 0 and support < price:
            support_dist = (price - support) / price * 100
            if support_dist < sl_pct:
                sl_pct = max(float(os.environ.get('SL_MIN_PCT','2.5')), support_dist * 0.95)

        # ── TP ديناميكي: نسبة Risk/Reward لا تقل عن 2:1 ──────
        rr_min = 2.0  # الحد الأدنى لنسبة المكسب/الخسارة

        if s == "S1":
            # RSI oversold: هدف أعلى لأن الارتداد قوي
            tp1_pct = max(sl_pct * rr_min, atr_pct * 1.5)
            tp1_pct = max(3.0, min(6.0, tp1_pct))   # واقعي: 3%-6%
            tp2_pct = tp1_pct * 1.6
            tp3_pct = tp2_pct * 1.3

        elif s == "S2":
            # momentum: هدف معتدل
            tp1_pct = max(sl_pct * rr_min, atr_pct * 1.5)
            tp2_pct = tp1_pct * 1.5
            tp3_pct = tp2_pct * 1.3

        elif s == "S4":
            # Early Accumulation: دخلنا مبكراً → نعطي وقتاً أكثر للتطور
            # أهداف مشابهة لـ S1 لأن الحركة لم تبدأ بعد
            tp1_pct = max(sl_pct * rr_min, atr_pct * 2.0)
            tp1_pct = max(4.0, min(12.0, tp1_pct))
            tp2_pct = tp1_pct * 2.0
            tp3_pct = tp2_pct * 1.5

        elif s == "NEW_LISTING":
            # listing جديد: تذبذب عالٍ جداً → أهداف أكبر
            tp1_pct = max(10.0, gain * 0.5)
            tp2_pct = tp1_pct * 2.0
            tp3_pct = tp1_pct * 3.5
            sl_pct  = max(5.0, atr_pct * 1.5)

        elif s in ("S5", "S6", "S7"):
            # Top Gainer / Early Mover: زخم قوي من السوق → أهداف طموحة
            # TP1 يعادل ~نصف الحركة المحققة بالفعل، TP2 يستهدف استمرار الموجة
            momentum_boost = min(1.5, 1.0 + (gain / 60) + (vol_r / 16))
            tp1_pct = max(sl_pct * rr_min, atr_pct * 1.5 * momentum_boost)
            tp1_pct = max(4.0, min(10.0, tp1_pct))   # واقعي: 4%-10% (كانت 5%-20% ولا تتحقق)
            tp2_pct = tp1_pct * 1.8
            tp3_pct = tp2_pct * 1.5

        else:  # S3 Rocket
            # rocket: الزخم قوي → TP بناءً على قوة الإشارة
            # كلما زاد gain_pct وvol_ratio كلما رفعنا الهدف
            momentum_boost = min(2.0, 1.0 + (gain / 50) + (vol_r / 10))
            tp1_pct = max(sl_pct * rr_min, atr_pct * 1.5 * momentum_boost)
            tp1_pct = max(3.0, min(15.0, tp1_pct))  # حدود: 3%-15%
            tp2_pct = tp1_pct * 1.8
            tp3_pct = tp2_pct * 1.5
            # إذا كانت مقاومة قريبة → اجعل TP1 قبلها قليلاً
            if resist > 0 and resist > price:
                resist_dist = (resist - price) / price * 100
                if resist_dist < tp1_pct:
                    tp1_pct = max(sl_pct * rr_min, resist_dist * 0.92)

        sl  = price * (1 - sl_pct  / 100)
        tp1 = price * (1 + tp1_pct / 100)
        tp2 = price * (1 + tp2_pct / 100)
        tp3 = price * (1 + tp3_pct / 100)

        _log(f"[Targets] {symbol} ATR={atr_pct:.2f}% SL={sl_pct:.2f}% "
             f"TP1={tp1_pct:.2f}% TP2={tp2_pct:.2f}% S/R={support:.4g}/{resist:.4g}")

        return {"sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3}


# ══════════════════════════════════════════════════════════════
# TRADE MONITOR — مراقبة كل 5 ثواني
# ══════════════════════════════════════════════════════════════
class TradeMonitor:
    def __init__(self, cfg: Config, executor: Executor,
                 slots: SlotManager, db: TradeDB,
                 closed_cooldown: dict = None):
        self.cfg      = cfg
        self.ex       = executor
        self.slots    = slots
        self.db       = db
        self._running = False
        self._pending: list[dict] = []
        self._reconcile_tick = 0
        # مشترك مع Orchestrator — نفس القاموس بالمرجع لمنع إعادة شراء الغبار
        self._closed_cooldown: dict[str, float] = closed_cooldown if closed_cooldown is not None else {}

    async def start(self):
        self._running = True
        _log("[Monitor] ✅ بدأ — مراقبة كل 5 ثواني")
        while self._running:
            try:
                await self._check_all()
            except Exception as e:
                _log(f"[Monitor] ⚠️ {e}")
            if self._pending:
                await self._retry_pending()
            self._reconcile_tick += self.cfg.monitor_interval
            if self._reconcile_tick >= self.cfg.reconcile_interval:
                self._reconcile_tick = 0
                await self._reconcile()
            await asyncio.sleep(self.cfg.monitor_interval)

    def stop(self):
        self._running = False

    def add_pending(self, task: dict):
        task.setdefault("attempts", 0)
        self._pending.append(task)
        _log(f"[Monitor] 📋 مهمة معلقة: {task.get('action')} {task.get('symbol')}")

    async def _retry_pending(self):
        remaining = []
        for task in self._pending:
            task["attempts"] += 1
            action = task.get("action")
            symbol = task.get("symbol", "")
            max_att = 5 if action == "emergency_sell" else 20
            if task["attempts"] > max_att:
                _log(f"[Monitor] ⚠️ {symbol}/{action} تجاوز {max_att} محاولة")
                continue
            try:
                state = self.slots.get(symbol)
                if action == "emergency_sell":
                    qty = task.get("qty", state.remaining_qty if state else 0)
                    if qty <= 0:
                        _log(f"[Monitor] 🧹 emergency_sell {symbol}: qty=0 → تجاهل (غبار)")
                        if state: self.slots.release(symbol)
                        continue
                    # ── تحقق من الرصيد الفعلي أولاً — إذا < $1 → غبار مباشرة ──
                    _price_now = self.ex.live_price(symbol)
                    _actual_val = await asyncio.get_event_loop().run_in_executor(
                        None, self.ex.fetch_coin_balance_usdt, symbol, _price_now
                    )
                    if _actual_val >= 0 and _actual_val < 1.0:
                        _log(f"[Monitor] 🧹 emergency_sell {symbol}: رصيد فعلي=${_actual_val:.4f} < $1 → غبار مباشرة")
                        if state and state.db_trade_id:
                            _pnl = (_price_now - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
                            self.db.close_trade(state.db_trade_id, _price_now, qty, "dust_cleanup",
                                                (_price_now - state.entry_price) * qty if state.entry_price else 0, _pnl)
                        await self._notify_close(state, _price_now, qty, "dust_cleanup", sold=False)
                        if state: self.slots.release(symbol)
                        continue
                    await asyncio.get_event_loop().run_in_executor(
                        None, self.ex.cancel_all_sells, symbol
                    )
                    sell_result = await asyncio.get_event_loop().run_in_executor(
                        None, self.ex.market_sell, symbol, qty
                    )
                    price = self.ex.live_price(symbol)
                    val = qty * price
                    if sell_result == True:
                        _log(f"[Monitor] ✅ Retry emergency_sell {symbol} نجح")
                        close_reason = "emergency_sl"
                    elif sell_result == "dust":
                        _log(f"[Monitor] 🧹 emergency_sell {symbol}: غبار (val=${val:.2f}) → إغلاق")
                        close_reason = "dust_cleanup"
                    else:
                        # فشل عادي → أعد المحاولة لاحقاً
                        remaining.append(task)
                        continue
                    if state and state.db_trade_id:
                        pnl = (price - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
                        self.db.close_trade(
                            state.db_trade_id, price, qty, close_reason,
                            (price - state.entry_price) * qty if state.entry_price else 0, pnl
                        )
                    await self._notify_close(state, price, qty, close_reason,
                                             sold=(sell_result == True))
                    self.slots.release(symbol)
                    continue
                elif action == "place_tp":
                    if state:
                        oid = await asyncio.get_event_loop().run_in_executor(
                            None, self.ex.place_limit_sell,
                            symbol, state.remaining_qty, state.tp1_price
                        )
                        if oid:
                            self.slots.update(symbol, tp1_order_id=oid)
                            _log(f"[Monitor] ✅ Retry place_tp {symbol} نجح")
                            continue
                remaining.append(task)
            except Exception as e:
                _log(f"[Monitor] Retry {symbol}/{action} #{task['attempts']}: {e}")
                remaining.append(task)
        self._pending = remaining

    async def _check_all(self):
        for state in self.slots.all():
            try:
                await self._check_slot(state)
            except Exception as e:
                _log(f"[Monitor] ⚠️ {state.symbol}: {e}")

    async def _check_slot(self, state: SlotState):
        """غلاف يمنع معالجة الصفقة نفسها بالتزامن أو بعد إغلاقها (كان يسبب إشعار إغلاق مزدوجاً)"""
        if self.slots.get(state.symbol) is not state:
            return                      # أُغلقت أو استُبدلت
        if getattr(state, "_busy", False):
            return                      # فحص آخر لنفس الصفقة قيد التنفيذ
        state._busy = True
        try:
            await self._check_slot_inner(state)
        finally:
            state._busy = False

    async def _check_slot_inner(self, state: SlotState):
        price = await asyncio.get_event_loop().run_in_executor(
            None, self.ex.live_price, state.symbol
        )
        if price <= 0:
            return

        # ── تحقق من الغبار قبل أي شيء — لكن لا تُغلق إذا كان هناك أوردر TP مفتوح ──
        qty = state.remaining_qty if state.remaining_qty > 0 else state.filled_qty
        # إذا كان هناك TP1 order مفتوح → لا تُغلق بسبب الغبار (الكمية محجوزة في "used")
        if state.tp1_order_id:
            # تحقق أن الأوردر لا يزال مفتوحاً فعلاً
            try:
                tp1_status = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.order_status, state.symbol, state.tp1_order_id
                )
                if tp1_status in ("open", "partially_filled"):
                    # الكمية محجوزة بالأوردر — استخدم filled_qty للحساب
                    qty = state.filled_qty
            except Exception:
                pass
        actual_val = await asyncio.get_event_loop().run_in_executor(
            None, self.ex.fetch_coin_balance_usdt, state.symbol, price
        )
        # استخدم الرصيد الفعلي (free+used) إذا كان متاحاً، وإلا استخدم qty من الذاكرة
        check_val = actual_val if actual_val >= 0 else (qty * price)
        # ── إغلاق الغبار: أقل من $1 مطلقاً، أو أقل من 20% من رأس المال (صفقة قديمة ميتة) ──
        cap_per_slot = self.cfg.capital_per_trade
        is_old_dust = (check_val < cap_per_slot * 0.20) and (state.capital > 0) and (check_val < state.capital * 0.25)
        # ── أوردر TP1 تنفّذ بالكامل على MEXC؟ → هذا ربح محقق وليس غباراً ──
        if (check_val < 1.0 or is_old_dust) and state.tp1_order_id:
            try:
                _o = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.exchange.fetch_order, state.tp1_order_id, state.symbol
                )
                if str(_o.get("status")) in ("closed", "filled"):
                    _fill  = float(_o.get("average") or _o.get("price") or price)
                    _fqty  = float(_o.get("filled") or qty)
                    _pp    = (_fill - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
                    _pu    = (_fill - state.entry_price) * _fqty if state.entry_price else 0
                    _log(f"[Monitor] 🎯 {state.symbol} أوردر TP1 تنفّذ كاملاً @ {_fill:.6g} → ربح {_pp:+.1f}%")
                    if state.db_trade_id:
                        self.db.close_trade(state.db_trade_id, _fill, _fqty, "tp1_filled_full", _pu, _pp)
                    await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
                        f"🎯 <b>TP1 تحقق — {state.symbol}</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"📥 دخول: <code>{state.entry_price:.6g}</code> → 📤 بيع فعلي: <code>{_fill:.6g}</code>\n"
                        f"💰 PnL: <code>{_pp:+.1f}% | ${_pu:+.2f}</code>\n"
                        f"✅ نُفّذ أوردر TP1 على MEXC وبيعت الكمية كلها", "trade_close")
                    self._closed_cooldown[state.symbol] = time.time()
                    self.slots.release(state.symbol)
                    return
            except Exception as _fe:
                _log(f"[Monitor] ⚠️ فحص أوردر TP1 {state.symbol}: {_fe}")
        if check_val < 1.0 or is_old_dust:
            # إلغاء أوردر TP1 المفتوح إن وُجد قبل إغلاق الصفقة
            if state.tp1_order_id:
                try:
                    self.ex.exchange.cancel_order(state.tp1_order_id, state.symbol)
                    _log(f"[Monitor] 🧹 {state.symbol} إلغاء TP1 order غبار ({state.tp1_order_id[:8]})")
                except Exception:
                    pass
                self.slots.update(state.symbol, tp1_order_id="")
        if (check_val < 1.0 or is_old_dust) and qty > 0:
            _log(f"[Monitor] 🧹 {state.symbol} غبار (val=${check_val:.4f} cap=${state.capital:.1f}) → محاولة بيع")
            # ── محاولة بيع الغبار قبل إغلاق الصفقة ──
            _dust_sold = False
            try:
                prec_qty = float(self.ex.exchange.amount_to_precision(state.symbol, qty * 0.99))
                if prec_qty > 0:
                    self.ex.exchange.create_market_sell_order(state.symbol, prec_qty)
                    _log(f"[Monitor] 🧹 {state.symbol} غبار → بيع إجباري qty={prec_qty:.6f}")
                    _dust_sold = True
            except Exception as _de2:
                _log(f"[Monitor] 🧹 {state.symbol} غبار → بيع فشل ({_de2})")
            if state.db_trade_id:
                pnl_pct_d = (price - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
                pnl_usd_d = (price - state.entry_price) * qty if state.entry_price else 0
                close_r2 = "dust_sold" if _dust_sold else "dust_cleanup"
                self.db.close_trade(state.db_trade_id, price, qty, close_r2, pnl_usd_d, pnl_pct_d)
            await self._notify_close(state, price, qty, close_r2, sold=_dust_sold)
            # cooldown 30 دقيقة بعد إغلاق الغبار لمنع إعادة الشراء الفورية
            self._closed_cooldown[state.symbol] = time.time()
            self.slots.release(state.symbol)
            return

        pnl_pct = (price - state.entry_price) / state.entry_price * 100

        if price > state.highest_price:
            self.slots.update(state.symbol, highest_price=price)
            state.highest_price = price

        if state.strategy in ("S3", "NEW_LISTING"):
            await self._handle_s3_partials(state, price, pnl_pct)

        await self._update_trailing(state, price, pnl_pct)

        if price <= state.sl_price and state.sl_price > 0:
            # ── تحقق من الرصيد الفعلي قبل البيع — منع حلقة الغبار ──
            actual_val = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.fetch_coin_balance_usdt, state.symbol, price
            )
            if actual_val >= 0 and actual_val < 1.0:
                # ── محاولة البيع حتى لو كانت القيمة < $1 (قد يقبله MEXC) ──
                sell_qty = state.remaining_qty or state.filled_qty
                _sold_dust = False
                if sell_qty > 0:
                    try:
                        prec_qty = float(self.ex.exchange.amount_to_precision(state.symbol, sell_qty * 0.99))
                        if prec_qty > 0:
                            self.ex.exchange.create_market_sell_order(state.symbol, prec_qty)
                            _log(f"[Monitor] 🧹 SL {state.symbol} غبار=${actual_val:.4f} → بيع إجباري qty={prec_qty:.6f}")
                            _sold_dust = True
                    except Exception as _de:
                        _log(f"[Monitor] 🧹 SL {state.symbol} غبار=${actual_val:.4f} → لا يمكن البيع ({_de}), إغلاق بدون بيع")
                if state.db_trade_id:
                    pnl_pct_sl = (price - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
                    pnl_usd_sl = (price - state.entry_price) * sell_qty if state.entry_price else 0
                    close_r = "dust_sold" if _sold_dust else "dust_cleanup"
                    self.db.close_trade(state.db_trade_id, price, sell_qty, close_r, pnl_usd_sl, pnl_pct_sl)
                await self._notify_close(state, price, sell_qty, close_r, sold=_sold_dust)
                self.slots.release(state.symbol)
                return
            _log(f"[Monitor] 🛑 SL {state.symbol} price={price:.6g} sl={state.sl_price:.6g}")
            await self._close_position(state, price, "sl")
            return

        if state.tp1_order_id and not state.partial1_done:
            status = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.order_status, state.symbol, state.tp1_order_id
            )
            if status in ("closed", "filled"):
                _log(f"[Monitor] 🎯 TP1 {state.symbol}")
                await self._on_tp1_filled(state, state.tp1_price, from_order=True)
                return
        elif not state.tp1_order_id and price >= state.tp1_price > 0 and not state.partial1_done:
            _log(f"[Monitor] 🎯 TP1 سعر {state.symbol}")
            await self._on_tp1_filled(state, price)
            return

        # ── TP2: بيع 50% عند الهدف الثاني (بعد TP1) ──
        if state.partial1_done and not state.partial2_done and state.tp2_price > 0 and price >= state.tp2_price:
            await self._on_tp2_reached(state, price)
            return

        # ── مراجعة دورية للأهداف كل 15 دقيقة ──
        await self._periodic_target_review(state, price)

    async def _periodic_target_review(self, state: SlotState, price: float):
        """
        مراجعة مستمرة للأهداف كل 15 دقيقة:
        - يُعيد حساب ATR من بيانات حية
        - يرفع SL إذا تحرّك السعر لصالحنا
        - يُعيد حساب TP1 إذا أصبح بعيداً جداً أو قريباً جداً
        - لا يُخفض SL أبداً
        - خروج ذكي مبكر: إذا مات الزخم والصفقة في الخسارة بعد ساعتين
        """
        REVIEW_INTERVAL = 900  # 15 دقيقة
        now = time.time()
        if now - state.last_target_review < REVIEW_INTERVAL:
            return

        # لا نراجع الأهداف بعد تحقيق TP1 (المرحلة الثانية يتولاها trailing)
        if state.partial1_done:
            self.slots.update(state.symbol, last_target_review=now)
            return

        # ══════════════════════════════════════════════════════
        # الخروج الذكي — ثلاثة مستويات
        # ══════════════════════════════════════════════════════
        time_in_trade = now - state.opened_at
        hrs_in_trade  = time_in_trade / 3600
        pnl_pct_now   = (price - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
        is_safe_sym   = state.symbol.replace("/USDT","") in {s.replace("/USDT","") for s in self.ex.SAFE_COINS}

        exit_reason = None
        exit_msg    = ""

        # ── المستوى 1: حد زمني مطلق — 48 ساعة بدون TP1 ──
        # صفقة عمرها يومان ولم تصل TP1 = ميتة، أطلق سراح رأس المال
        MAX_TRADE_HOURS = 48
        if hrs_in_trade >= MAX_TRADE_HOURS and not state.partial1_done:
            exit_reason = "max_time_exceeded"
            exit_msg = (
                f"⏰ تجاوز الحد الزمني — {state.symbol.replace('/USDT','')}\n"
                f"⏱ في الصفقة: {hrs_in_trade:.0f} ساعة (حد 48h)\n"
                f"📊 P&L: {pnl_pct_now:+.1f}%\n"
                f"💡 تحرير رأس المال للفرص الجديدة"
            )

        # ── المستوى 1.5: صفقة راكدة — 12 ساعة وحركة أقل من ±1% بلا TP1 ──
        # تحجز خانة وتمنع فرصاً أفضل → نحرر رأس المال
        elif (hrs_in_trade >= float(os.environ.get("STALE_HOURS", "12"))
              and abs(pnl_pct_now) < float(os.environ.get("STALE_BAND_PCT", "1.0"))
              and not state.partial1_done):
            exit_reason = "stale_flat"
            exit_msg = (
                f"💤 صفقة راكدة — {state.symbol.replace('/USDT','')}\n"
                f"⏱ في الصفقة: {hrs_in_trade:.0f} ساعة\n"
                f"📊 P&L: {pnl_pct_now:+.1f}% (ضمن ±1%)\n"
                f"💡 تحرير الخانة لفرصة أفضل"
            )

        # ── المستوى 2: 24 ساعة + خسارة + زخم ميت ──
        # صفقة يوم كامل في الخسارة ولا أمل
        elif hrs_in_trade >= 24 and pnl_pct_now <= -2.0 and not state.partial1_done:
            try:
                df1h = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.fetch_ohlcv, state.symbol, "1h", 24
                )
                if df1h is not None and len(df1h) >= 10:
                    rsi_1h = calc_rsi(df1h["close"])
                    macd_l, macd_s, macd_h = calc_macd(df1h["close"])
                    # زخم ميت تماماً: RSI منخفض + MACD هابط
                    if rsi_1h <= 48 and macd_h < 0:
                        exit_reason = "dead_momentum_24h"
                        exit_msg = (
                            f"🧠 زخم ميت بعد 24h — {state.symbol.replace('/USDT','')}\n"
                            f"⏱ في الصفقة: {hrs_in_trade:.0f} ساعة\n"
                            f"📉 P&L: {pnl_pct_now:+.1f}%\n"
                            f"📊 RSI={rsi_1h:.0f} | MACD hist={macd_h:.5f}\n"
                            f"💡 لا مؤشر على انتعاش قريب"
                        )
            except Exception as e:
                _log(f"[SmartExit] ⚠️ 24h check {state.symbol}: {e}")

        # ── المستوى 3: ساعتان + خسارة + سعر هابط + RSI ميت ──
        # الخروج الكلاسيكي للحالات الواضحة
        elif hrs_in_trade >= 2 and pnl_pct_now <= -1.5 and not exit_reason:
            try:
                df15 = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.fetch_ohlcv, state.symbol, "15m", 20
                )
                if df15 is not None and len(df15) >= 10:
                    rsi_now = calc_rsi(df15["close"])
                    last4 = df15["close"].iloc[-4:].values
                    price_falling = last4[-1] < last4[0]
                    if rsi_now <= 40 and price_falling:
                        exit_reason = "smart_exit_dead_momentum"
                        exit_msg = (
                            f"🧠 خروج ذكي مبكر — {state.symbol.replace('/USDT','')}\n"
                            f"⏱ في الصفقة: {hrs_in_trade:.1f} ساعة\n"
                            f"📉 P&L: {pnl_pct_now:+.1f}%\n"
                            f"📊 RSI={rsi_now:.0f} (زخم ميت)\n"
                            f"💡 الخروج الآن أفضل من انتظار SL"
                        )
            except Exception as e:
                _log(f"[SmartExit] ⚠️ {state.symbol}: {e}")

        # ── تنفيذ الخروج (أياً كان المستوى) ──
        if exit_reason:
            hrs = time_in_trade / 3600
            _log(f"[SmartExit] 🚪 {state.symbol} [{exit_reason}] "
                 f"pnl={pnl_pct_now:.1f}% منذ {hrs:.1f}h")
            try:
                import urllib.request as _ur2, urllib.parse as _up2
                _url = (f"https://api.telegram.org/bot{self.cfg.telegram_token}"
                        f"/sendMessage?chat_id={self.cfg.telegram_chat_id}"
                        f"&text={_up2.quote(exit_msg)}")
                _ur2.urlopen(_url, timeout=5)
            except Exception:
                pass
            # قياس: ماذا يفعل السعر بعد هذا الخروج؟ (يظهر في /shadow قسم «بعد الخروج»)
            try:
                if price and price > 0:
                    self.db.execute(
                        "INSERT INTO shadow_signals (symbol,strategy,reason,price0) VALUES (%s,%s,%s,%s)",
                        (state.symbol, str(state.strategy), ("exit_" + exit_reason)[:60], float(price)))
            except Exception:
                pass
            await self._close_position(state, price, exit_reason)
            return

        sym = state.symbol
        old_sl  = state.sl_price
        old_tp1 = state.tp1_price

        try:
            # ── حساب ATR من OHLCV حية ──
            atr_pct = 0.0
            try:
                df = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.fetch_ohlcv, sym, "1h", 50
                )
                if df is not None and len(df) >= 10:
                    hi = df["high"].values
                    lo = df["low"].values
                    cl = df["close"].values
                    tr = [max(hi[i]-lo[i], abs(hi[i]-cl[i-1]), abs(lo[i]-cl[i-1]))
                          for i in range(1, len(cl))]
                    atr = sum(tr[-14:]) / min(14, len(tr))
                    atr_pct = round((atr / cl[-1]) * 100, 3)
            except Exception:
                pass
            if atr_pct <= 0:
                atr_pct = 2.5

            sl_pct      = max(1.5, min(6.0, atr_pct * 1.2))
            tp1_pct_min = sl_pct * 2.0  # RR 2:1 الحد الأدنى

            new_sl  = old_sl
            new_tp1 = old_tp1
            note    = "لا تغيير"

            # ─── إذا كان هناك TP1 order مفتوح على البورصة ───
            if state.tp1_order_id:
                # فقط تحقق من صحة SL — ولا تُغيّر TP1
                # إذا السعر ارتفع كثيراً فوق نقطة الدخول → ارفع SL للتعادل
                if price >= state.entry_price * 1.015 and old_sl < state.entry_price:
                    breakeven = state.entry_price * 1.001
                    new_sl = max(old_sl, breakeven)
                    note = f"SL رُفع للتعادل {new_sl:.6g} (TP1 order مفتوح)"
                else:
                    self.slots.update(sym, last_target_review=now)
                    return

            # ─── TP1 تم تحقيقه فعلاً (سعر تجاوز TP1) ───
            elif old_tp1 > 0 and price >= old_tp1 * 0.98:
                if not state.partial1_done:
                    # ✅ بيع 50% الآن + رفع SL للتعادل + تفعيل trailing
                    await self._on_tp1_filled(state, price)
                    self.slots.update(sym, last_target_review=now)
                    return  # _on_tp1_filled تتولى كل شيء
                else:
                    # partial1 مكتمل بالفعل → فقط تأكد SL عند التعادل
                    new_sl = max(old_sl, state.entry_price * 1.001)
                    note = f"✅ TP1 محقق (partial مكتمل) → SL={new_sl:.6g}"

            # ─── TP1 لا يزال أمامنا ───
            elif old_tp1 > 0:
                tp1_dist_pct = (old_tp1 - price) / price * 100

                if tp1_dist_pct > atr_pct * 3.5:
                    # TP1 بعيد جداً (> 3.5× ATR) → أعد حسابه
                    new_tp1_pct = max(tp1_pct_min, atr_pct * 1.5)
                    new_tp1_pct = min(new_tp1_pct, 15.0)
                    new_tp1 = price * (1 + new_tp1_pct / 100)
                    candidate_sl = price * (1 - sl_pct / 100)
                    candidate_sl = min(candidate_sl, state.entry_price * 0.99)
                    new_sl = max(old_sl, candidate_sl)
                    note = f"♻️ TP1 بعيد ({tp1_dist_pct:.1f}%) → أُعيد: {new_tp1:.6g}"

                elif tp1_dist_pct < atr_pct * 0.5:
                    # TP1 قريب جداً (< 0.5× ATR) → وسّع قليلاً
                    new_tp1_pct = max(tp1_pct_min, atr_pct * 1.2)
                    new_tp1 = price * (1 + new_tp1_pct / 100)
                    new_sl = max(old_sl, old_sl)  # احتفظ بـ SL
                    note = f"🔼 TP1 قريب جداً → وُسِّع إلى {new_tp1:.6g}"

                else:
                    # TP1 معقول → تحقق فقط هل يمكن رفع SL
                    if price > state.entry_price * 1.02:
                        # السعر ارتفع +2% → حرّك SL للتعادل
                        breakeven = state.entry_price * 1.001
                        new_sl = max(old_sl, breakeven)
                        if new_sl > old_sl:
                            note = f"🛡 SL رُفع للتعادل {new_sl:.6g}"
                        else:
                            note = f"TP1={old_tp1:.6g} معقول ({tp1_dist_pct:.1f}% متبقٍ)"
                    else:
                        note = f"TP1={old_tp1:.6g} معقول ({tp1_dist_pct:.1f}% متبقٍ)"

            # ── تطبيق التغييرات إذا وُجدت ──
            sl_changed  = abs(new_sl  - old_sl)  > old_sl  * 0.001
            tp1_changed = abs(new_tp1 - old_tp1) > old_tp1 * 0.001

            if sl_changed or tp1_changed:
                self.slots.update(sym, sl_price=new_sl, tp1_price=new_tp1, last_target_review=now)
                if state.db_trade_id:
                    self.db.update_targets(state.db_trade_id, new_sl, new_tp1)
                _log(f"[Monitor] 🎯 {sym} مراجعة أهداف: ATR={atr_pct:.2f}% | "
                     f"SL:{old_sl:.6g}→{new_sl:.6g} | TP1:{old_tp1:.6g}→{new_tp1:.6g} | {note}")
                await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
                    f"🎯 <b>مراجعة أهداف — {sym}</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    f"📊 ATR = {atr_pct:.2f}%\n"
                    f"🛡 SL : <code>{old_sl:.6g}</code> → <code>{new_sl:.6g}</code>\n"
                    f"🏹 TP1: <code>{old_tp1:.6g}</code> → <code>{new_tp1:.6g}</code>\n"
                    f"📝 {note}", "review"
                )
            else:
                _log(f"[Monitor] 🔍 {sym} مراجعة أهداف: {note} (ATR={atr_pct:.2f}%)")
                self.slots.update(sym, last_target_review=now)

        except Exception as e:
            _log(f"[Monitor] ⚠️ مراجعة أهداف {sym}: {e}")
            self.slots.update(sym, last_target_review=now)

    async def _handle_s3_partials(self, state: SlotState, price: float, pnl_pct: float):
        """
        نظام هدفين:
        - TP1: بيع 50% عند الهدف الأول → ربح مضمون
        - الباقي 50%: trailing stop ديناميكي يتبع السعر للأعلى
        """
        if state.partial1_done:
            # المرحلة الثانية: trailing للباقي فقط — يتولاها _update_trailing
            return
        if state.tp1_order_id:
            return   # أوردر TP1 على البورصة هو من يتولى الهدف الأول

        # TP1 لم يُحقَّق بعد → لا شيء
        if price < state.tp1_price:
            return

        # ✅ وصل لـ TP1 → بيع 50% الآن
        qty_tp1 = state.filled_qty * 0.50
        # ✅ نموذج Trailing الموحد: لا بيع عند TP1 — فقط رفع SL للتعادل
        breakeven_sl = state.entry_price * 1.001
        self.slots.update(state.symbol,
            partial1_done=True,
            remaining_qty=state.filled_qty,  # الكمية كاملة تتابع
            sl_price=max(state.sl_price, breakeven_sl),
            trailing_sl=max(state.trailing_sl, breakeven_sl)
        )
        if state.db_trade_id:
            self.db.update_partial1(state.db_trade_id, state.filled_qty, breakeven_sl)

        _log(f"[Monitor] 🎯 TP1 {state.symbol} +{pnl_pct:.1f}% | "
             f"SL→تعادل={breakeven_sl:.6g} | الكمية كاملة تتابع trailing")

        await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
            f"🎯 <b>TP1 — {state.symbol}</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ وصل +{pnl_pct:.1f}% — SL رُفع للتعادل\n"
            f"🔄 الكمية كاملة تتابع مع Trailing Stop\n"
            f"🛡 SL محمي عند نقطة التعادل", "review"
        )

    def _tp1_lock_sl(self, state: SlotState, base: float = 0.0) -> float:
        """وقف بعد TP1: أسفل سعر TP1 بقليل (يحجز معظم الربح) — لا يقل عن التعادل.
        الهامش = 0.4×ATR بين 0.5% و1.5% (يُلغى بـ TP1_LOCK_BUFFER_MIN=-1)."""
        be = state.entry_price * 1.001
        try:
            bmin = float(os.environ.get("TP1_LOCK_BUFFER_MIN", "0.5"))
            # الأساس: سعر TP1 الفعلي (fill)، وإلا الأدنى بين tp1 المعدّل والقمة — حتى لا يتجاوز السعر
            ref = base if base > 0 else min(state.tp1_price, state.highest_price or state.tp1_price)
            if bmin < 0 or ref <= state.entry_price:
                return be
            bmax = float(os.environ.get("TP1_LOCK_BUFFER_MAX", "1.5"))
            atr = state.atr_pct if state.atr_pct > 0 else 2.0
            buf = max(bmin, min(bmax, atr * 0.4))
            return max(be, ref * (1 - buf / 100))
        except Exception:
            return be

    async def _update_trailing(self, state: SlotState, price: float, pnl_pct: float):
        """
        Trailing Stop ديناميكي — نموذج موحد:
        - يبدأ من لحظة الدخول (لا انتظار لـ TP1)
        - مسافة trailing = ATR-based (2-4%) قبل TP1، أضيق (1.5-3%) بعده
        - عند TP1: SL يرتفع للتعادل فقط بدون بيع → الكمية كاملة تتابع
        - SL لا ينزل أبداً تحت نقطة التعادل بعد TP1
        """
        atr_pct = state.atr_pct if state.atr_pct > 0 else 2.0

        if not state.partial1_done:
            # ─── قبل TP1: trailing واسع يحمي من انهيار مفاجئ ───
            # لا يبدأ trailing إلا بعد +1% (تجنب الضوضاء الأولى)
            if pnl_pct < 1.0:
                return
            trail_pct = max(2.0, min(4.0, atr_pct * 1.2))
            new_trail_sl = state.highest_price * (1 - trail_pct / 100)
            # لا يتجاوز الـ SL الأصلي للأسفل
            new_trail_sl = max(new_trail_sl, state.sl_price)
            # ── قفل ربح تدريجي حسب القمة (قمة:ربح_مقفل %) — يمنع تحوّل ربح إلى خسارة ──
            try:
                _peak = (state.highest_price - state.entry_price) / state.entry_price * 100
                for _pk, _lk in sorted(
                        (tuple(float(x) for x in p.split(":")) for p in
                         os.environ.get("PROFIT_LOCK_LADDER", "1.0:-0.8,1.5:0.1,2.5:1.0,3.5:2.0").split(",") if ":" in p),
                        reverse=True):
                    if _peak >= _pk:
                        new_trail_sl = max(new_trail_sl, state.entry_price * (1 + _lk / 100))
                        break
            except Exception:
                pass
        else:
            # ─── بعد TP1: trailing ضيق + SL لا ينزل تحت التعادل ───
            _tmin = float(os.environ.get("TRAIL_MIN_PCT", "1.5"))   # أقرب مسافة من القمة
            _tmax = float(os.environ.get("TRAIL_MAX_PCT", "3.0"))   # أبعد مسافة من القمة
            trail_pct = max(_tmin, min(_tmax, atr_pct * 1.0))
            new_trail_sl = state.highest_price * (1 - trail_pct / 100)
            # ── حماية نسبة من الارتفاع: SL لا ينزل تحت (دخول + keep × (القمة − الدخول)) ──
            # 70% بعد TP1، و80% بعد وصول القمة لـ TP2 — تُؤخذ الأعلى بين القاعدتين
            _tp2_passed = state.partial2_done or (state.tp2_price > 0 and state.highest_price >= state.tp2_price)
            _keep = float(os.environ.get("TRAIL_KEEP_RATIO_TP2", "0.8")) if _tp2_passed \
                    else float(os.environ.get("TRAIL_KEEP_RATIO", "0.7"))
            _keep = min(0.95, max(0.0, _keep))
            if state.highest_price > state.entry_price:
                new_trail_sl = max(new_trail_sl,
                                   state.entry_price + _keep * (state.highest_price - state.entry_price))
            breakeven = state.entry_price * 1.001
            new_trail_sl = max(new_trail_sl, breakeven, self._tp1_lock_sl(state))

        if new_trail_sl > state.trailing_sl:
            self.slots.update(state.symbol, trailing_sl=new_trail_sl)
            if new_trail_sl > state.sl_price:
                self.slots.update(state.symbol, sl_price=new_trail_sl)
                if state.db_trade_id:
                    self.db.update_sl(state.db_trade_id, new_trail_sl)
                _log(f"[Monitor] 📈 Trailing {state.symbol} → SL={new_trail_sl:.6g} "
                     f"(قمة={state.highest_price:.6g} trail={trail_pct:.1f}%)")

    async def _on_tp1_filled(self, state: SlotState, price: float, from_order: bool = False):
        """TP1 مُحقَّق — بيع نسبة (TP1_SELL_RATIO=50%) + SL للتعادل + الباقي يتابع TP2/Trailing"""
        ratio     = min(1.0, max(0.1, float(os.environ.get("TP1_SELL_RATIO", "0.5"))))
        total_qty = state.remaining_qty if state.remaining_qty > 0 else state.filled_qty
        sold_qty, fill_price, sell_note = 0.0, price, ""

        if from_order:
            # الأوردر على MEXC تنفّذ — اقرأ الكمية وسعر التنفيذ الفعليين
            try:
                o = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.exchange.fetch_order, state.tp1_order_id, state.symbol
                )
                sold_qty   = float(o.get("filled") or total_qty * ratio)
                fill_price = float(o.get("average") or o.get("price") or price)
            except Exception:
                sold_qty = total_qty * ratio
        else:
            # لا يوجد أوردر على البورصة → بيع بالسوق للنسبة المحددة
            want = total_qty * ratio
            res = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.market_sell, state.symbol, want
            )
            if res is True:
                sold_qty = want
            else:
                sell_note = "\n⚠️ تعذّر بيع جزء TP1 (قيمة صغيرة أو خطأ) — الكمية كاملة تتابع"
                _log(f"[Monitor] ⚠️ TP1 بيع جزئي {state.symbol} فشل ({res})")

        remaining    = max(total_qty - sold_qty, 0.0) if sold_qty > 0 else total_qty
        realized     = (fill_price - state.entry_price) * sold_qty if sold_qty > 0 else 0.0
        pnl_pct      = (fill_price - state.entry_price) / state.entry_price * 100
        breakeven_sl = self._tp1_lock_sl(state, fill_price)   # أسفل TP1 بقليل (لا يقل عن التعادل)
        self.slots.update(state.symbol,
            partial1_done=True,
            remaining_qty=remaining,
            sl_price=max(state.sl_price, breakeven_sl),
            trailing_sl=max(state.trailing_sl, breakeven_sl),
            tp1_order_id="",
            realized_usd=state.realized_usd + realized,
            highest_price=max(state.highest_price, fill_price),
        )
        if state.db_trade_id:
            self.db.update_partial1(state.db_trade_id, remaining, breakeven_sl, realized)
            try:
                self.db.update_tp1_order_id(state.db_trade_id, "")
            except Exception:
                pass

        _log(f"[Monitor] 🎯 TP1 {state.symbol} +{pnl_pct:.1f}% | بيع {sold_qty:.6g} ({ratio*100:.0f}%) "
             f"محقق ${realized:+.2f} | SL→تعادل | الباقي {remaining:.6g} يتابع")
        await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
            f"🎯 <b>TP1 — {state.symbol}</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ بيع {ratio*100:.0f}% عند <code>{fill_price:.6g}</code> (+{pnl_pct:.1f}%)\n"
            f"💰 ربح محقق: <code>${realized:+.2f}</code>\n"
            f"🛡 SL للباقي رُفع تحت TP1 بقليل: <code>{breakeven_sl:.6g}</code> (يحجز معظم الربح)\n"
            f"🔄 الباقي يتابع نحو TP2 ثم Trailing — لا خسارة ممكنة على هذا الجزء"
            f"{sell_note}", "trade_close"
        )

    async def _on_tp2_reached(self, state: SlotState, price: float):
        """TP2 وصل: لا بيع ثابت (TP2_SELL_RATIO=0)؛ يُشدّ الـ trailing إلى 80% من الارتفاع فقط"""
        pnl_pct   = (price - state.entry_price) / state.entry_price * 100
        total_qty = state.remaining_qty if state.remaining_qty > 0 else state.filled_qty
        ratio     = min(0.9, max(0.0, float(os.environ.get("TP2_SELL_RATIO", "0"))))
        sell_qty, realized_tp2 = 0.0, 0.0

        if ratio > 0:
            want = total_qty * ratio
            result = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.market_sell, state.symbol, want
            )
            if result is True:
                sell_qty = want
                realized_tp2 = (price - state.entry_price) * sell_qty
            else:
                _log(f"[Monitor] ⚠️ TP2 بيع جزئي {state.symbol} فشل ({result})")

        remaining_after_tp2 = total_qty - sell_qty
        # SL يرتفع فوق TP1 على الأقل؛ والـ trailing يتولى الباقي بنسبة حماية 80%
        new_sl = max(state.sl_price, state.tp1_price * 1.002)
        self.slots.update(state.symbol,
            partial2_done=True,
            remaining_qty=remaining_after_tp2,
            sl_price=new_sl,
            trailing_sl=max(state.trailing_sl, new_sl),
            realized_usd=state.realized_usd + realized_tp2,
        )
        if state.db_trade_id:
            self.db.update_partial2(state.db_trade_id, remaining_after_tp2, new_sl, realized_tp2)

        keep = float(os.environ.get("TRAIL_KEEP_RATIO_TP2", "0.8"))
        sold_line = (f"💰 بيع {ratio*100:.0f}% بربح ${realized_tp2:+.2f}\n" if sell_qty > 0
                     else "🚫 لا بيع عند TP2 — الكمية تتابع الارتفاع\n")
        await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
            f"🎯🎯 <b>TP2 — {state.symbol}</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ وصل +{pnl_pct:.1f}% @ <code>{price:.6g}</code>\n"
            f"{sold_line}"
            f"🔒 الـ trailing شُدّ: يحمي {keep*100:.0f}% من الارتفاع من القمة\n"
            f"🛡 SL الأدنى: <code>{new_sl:.6g}</code>", "review"
        )

    async def _notify_close(self, state, price: float, qty: float, reason: str,
                            sold: bool = True):
        """إشعار موحّد لأي إغلاق لا يمر عبر _close_position (غبار، طوارئ...)"""
        if not state:
            return
        try:
            entry   = state.entry_price
            pnl_pct = (price - entry) / entry * 100 if entry else 0
            pnl_usd = (price - entry) * qty if entry else 0
            if state.partial2_done or state.partial1_done:
                emoji, title = "🏁", "إغلاق نهائي بعد TP1"
            elif reason == "emergency_sl":
                emoji, title = "🛑", "SL (بيع طوارئ)"
            elif pnl_pct > 0:
                emoji, title = "🎯", "إغلاق بربح"
            else:
                emoji, title = "🛑", "إغلاق بخسارة (SL)"
            if sold:
                note = ""
            else:
                note = ("\n⚠️ <b>أُغلقت في السجل فقط</b> — قيمتها أقل من $1 "
                        "فلم يقبل MEXC البيع، والكمية ما زالت في المحفظة (غبار)")
            await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
                f"{emoji} <b>{title} — {state.symbol}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"📥 دخول: <code>{entry:.6g}</code> → 📤 خروج: <code>{price:.6g}</code>\n"
                f"💰 PnL: <code>{pnl_pct:+.1f}% | ${pnl_usd:+.2f}</code>"
                f"{note}", "trade_close"
            )
        except Exception as e:
            _log(f"[Monitor] ⚠️ _notify_close {getattr(state,'symbol','?')}: {e}")

    async def _close_position(self, state: SlotState, price: float, reason: str):
        if self.slots.get(state.symbol) is None:
            return   # أُغلقت بالفعل — لا إغلاق ولا إشعار ثانٍ
        qty = state.remaining_qty if state.remaining_qty > 0 else state.filled_qty
        # ── حرّر الكمية المحجوزة في أوردر TP1 قبل البيع بالسوق (سبب فشل AVAX/HTX) ──
        await asyncio.get_event_loop().run_in_executor(
            None, self.ex.cancel_all_sells, state.symbol
        )
        if state.tp1_order_id:
            self.slots.update(state.symbol, tp1_order_id="")
            if state.db_trade_id:
                try:
                    self.db.update_tp1_order_id(state.db_trade_id, "")
                except Exception:
                    pass
        result = await asyncio.get_event_loop().run_in_executor(
            None, self.ex.market_sell, state.symbol, qty
        )
        # dust = القيمة أقل من $1، نعتبرها مُباعة ونُغلق الصفقة
        if result == "dust":
            _log(f"[Monitor] 🧹 {state.symbol} غبار (< $1) → إغلاق الصفقة بدون بيع")
            if state.db_trade_id:
                pnl_pct = (price - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
                pnl_usd = (price - state.entry_price) * qty if state.entry_price else 0
                self.db.close_trade(state.db_trade_id, price, qty, "dust_cleanup", pnl_usd, pnl_pct)
            await self._notify_close(state, price, qty, "dust_cleanup", sold=False)
            self.slots.release(state.symbol)
            return
        if not result:
            self.add_pending({"action": "emergency_sell", "symbol": state.symbol, "qty": qty})
            return
        pnl_pct = (price - state.entry_price) / state.entry_price * 100
        pnl_usd = (price - state.entry_price) * qty
        if state.db_trade_id:
            self.db.close_trade(state.db_trade_id, price, qty, reason, pnl_usd, pnl_pct)
        self.slots.release(state.symbol)

        _hi = max(state.highest_price, price)
        _kept = (price - state.entry_price) / (_hi - state.entry_price) * 100 if _hi > state.entry_price else 0
        peak_note = (f"\n📈 القمة: {_hi:.6g} → خروج: {price:.6g} (حُفظ {_kept:.0f}% من الارتفاع)"
                     if state.partial1_done and _hi > state.entry_price else "")
        # ── صياغة الإشعار حسب السبب والنتيجة ──
        if state.partial2_done:
            emoji = "🏆"
            title = "Trailing Stop — إغلاق نهائي"
            partial_note = (f"\n✅ TP1 وTP2 سبقا — محقق ${state.realized_usd:+.2f}\n🏁 الباقي أُغلق الآن"
                            f"\n💵 إجمالي الصفقة: ${pnl_usd + state.realized_usd:+.2f}" + peak_note)
        elif state.partial1_done:
            # أُغلق بعد TP1 → دائماً ربح (trailing حمى نقطة التعادل)
            emoji = "🏁"
            title = "Trailing Stop — إغلاق نهائي"
            partial_note = (f"\n✅ TP1 سبق — محقق ${state.realized_usd:+.2f}\n🔄 الباقي أُغلق الآن"
                            f"\n💵 إجمالي الصفقة: ${pnl_usd + state.realized_usd:+.2f}" + peak_note)
        elif reason == "max_time_exceeded":
            emoji, title, partial_note = "⏰", "خروج زمني (48 ساعة)", ""
        elif reason == "dead_momentum_24h":
            emoji, title, partial_note = "🧠", "خروج — زخم ميت بعد 24 ساعة", ""
        elif reason == "smart_exit_dead_momentum":
            emoji = "🧠"
            title = "خروج ذكي — زخم ميت"
            partial_note = ""
        elif reason == "sl" and abs(pnl_pct) < 0.3:
            emoji, title, partial_note = "🛡", "SL عند التعادل (حماية)", ""
        elif pnl_pct > 0:
            emoji = "🎯"
            title = "TP"
            partial_note = ""
        else:
            emoji = "🛑"
            title = "SL"
            partial_note = ""

        await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
            f"{emoji} <b>{title} — {state.symbol}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 PnL: <code>{pnl_pct:+.1f}% | ${pnl_usd:+.2f}</code>"
            f"{partial_note}", "trade_close"
        )

    async def _reconcile(self):
        try:
            db_trades = self.db.get_open_trades()
            if not db_trades:
                return
            bal = self.ex.exchange.fetch_balance({"type": "spot"})
            for t in db_trades:
                sym = t["symbol"]
                if not self.slots.get(sym):
                    base = sym.replace("/USDT", "")
                    # ✅ استخدم free + used (العملة قد تكون محجوزة في أوردر TP1 مفتوح)
                    free_qty = float(bal.get(base, {}).get("free", 0))
                    used_qty = float(bal.get(base, {}).get("used", 0))
                    actual_qty = free_qty + used_qty
                    val = actual_qty * self.ex.live_price(sym)

                    # ✅ إذا كان هناك أوردر TP1 مفتوح → لا تُغلق أبداً
                    tp1_id = t.get("tp1_order_id", "") or ""
                    if tp1_id:
                        try:
                            status = self.ex.order_status(sym, tp1_id)
                            if status in ("open", "partially_filled"):
                                # الأوردر حي — لا تغلق الصفقة، أعد إدخالها في slots
                                _log(f"[Reconcile] 🛡 {sym}: TP1 order مفتوح ({tp1_id[:8]}) → استرداد")
                                entry = float(t.get("entry_price", 0))
                                sl    = float(t.get("sl_price", 0)) or entry * 0.97
                                tp1   = float(t.get("tp1_price", 0)) or entry * 1.05
                                qty   = max(actual_qty, float(t.get("filled_qty", 0)))
                                cap   = float(t.get("capital_usd", qty * self.ex.live_price(sym)))
                                # فحص صحة SL/TP — إذا كانت مكسورة نُعيد حسابها من السعر الحالي
                                cur_price = self.ex.live_price(sym)
                                if 0 < cur_price < 1e-9:
                                    _log(f"[Reconcile] 🚫 {sym}: سعر={cur_price:.3e} < 1e-9 — عملة ميتة، تخطي")
                                    continue
                                if entry > 0 and cur_price > 0:
                                    sl_pct  = abs(sl - entry) / entry if entry > 0 else 0
                                    tp1_pct = abs(tp1 - entry) / entry if entry > 0 else 0
                                    if (sl <= 0 or tp1 <= 0) or (not bool(t.get('partial1_done', False)) and (sl_pct < 0.001 or tp1_pct < 0.001 or sl >= price or tp1 <= entry)):
                                        # SL/TP مكسورة → أعد الحساب من السعر الحالي
                                        sl  = cur_price * 0.97
                                        tp1 = cur_price * 1.03
                                        _log(f"[Reconcile] 🔧 {sym}: SL/TP مكسور → أُعيد حساب SL={sl:.6g} TP={tp1:.6g}")
                                state = SlotState(
                                    symbol=sym, strategy=t.get("strategy", "RESTORED"),
                                    entry_price=entry, filled_qty=qty, remaining_qty=qty,
                                    capital=cap, sl_price=sl, tp1_price=tp1,
                                    tp2_price=float(t.get("tp2_price", 0)),
                                    tp3_price=float(t.get("tp3_price", 0)),
                                    tp1_order_id=tp1_id, db_trade_id=t["id"],
                                    highest_price=self.ex.live_price(sym),
                                    partial1_done=bool(t.get("partial1_done", False)),
                                    partial2_done=bool(t.get("partial2_done", False)),
                                    opened_at=(t["opened_at"].timestamp() if t.get("opened_at") else time.time()),
                                    realized_usd=float(t.get("realized_usd") or 0),
                                )
                                self.slots.occupy(state)
                                continue
                        except Exception:
                            pass

                    if val < 1.0:
                        self.db.close_trade(
                            t["id"], float(t.get("entry_price", 0)),
                            0, "reconcile_ghost", 0, 0
                        )
                        _log(f"[Reconcile] 🧹 {sym}: صفقة DB بدون رصيد (free={free_qty:.4f} used={used_qty:.4f}) → أُغلقت")
                        await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id,
                            f"👻 <b>أُغلقت في السجل — {sym}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"لم نجد رصيداً لها في المحفظة (بيعت خارج البوت أو عبر أوردر TP على MEXC).\n"
                            f"النتيجة الفعلية غير معروفة — راجع سجل أوامر MEXC", "trade_close")
        except Exception as e:
            _log(f"[Reconcile] ⚠️ {e}")


# ══════════════════════════════════════════════════════════════
# AUTO-HEAL
# ══════════════════════════════════════════════════════════════
class AutoHeal:
    def __init__(self, cfg: Config, ex: Executor, slots: SlotManager, db: TradeDB):
        self.cfg   = cfg
        self.ex    = ex
        self.slots = slots
        self.db    = db

    def run(self) -> list[str]:
        actions = []
        _log("[AutoHeal] 🔧 بدء الفحص...")
        try:
            db_trades    = self.db.get_open_trades()
            cap_per_slot = self._calc_capital()
            bal          = self.ex.exchange.fetch_balance({"type": "spot"})
            # free + used: يشمل الكميات المقيدة بأوردرات TP مفتوحة
            freqd        = {k: float(v.get("free", 0)) + float(v.get("used", 0))
                            for k, v in bal.items()
                            if isinstance(v, dict) and
                            (float(v.get("free", 0)) + float(v.get("used", 0))) > 0}
            db_symbols   = {t["symbol"] for t in db_trades}
            # الصفقات المغلقة حديثاً كـ DUST أو dust_cleanup — لا نُعيد تسجيلها
            dust_symbols: set = set()
            try:
                dust_rows = self.db.execute(
                    "SELECT DISTINCT symbol FROM trades WHERE "
                    "(strategy='DUST' OR exit_type IN ('dust_cleanup','dust_sold','dust_unsellable','dead_coin_autoheal','heal_dust')) "
                    "AND closed_at > NOW() - INTERVAL '6 hours'",
                    fetch=True
                )
                if dust_rows:
                    dust_symbols = {r["symbol"] for r in dust_rows}
                    _log(f"[AutoHeal] 🚫 رموز الغبار المحمية: {len(dust_symbols)} رمز")
            except Exception as _dse:
                _log(f"[AutoHeal] ❌ استعلام رموز الغبار فشل: {_dse}")

            for t in db_trades:
                sym   = t["symbol"]
                base  = sym.replace("/USDT", "")
                price = self.ex.live_price(sym)

                # ── فلتر السعر: عملات بسعر < 1e-9 شبه ميتة → أغلق مباشرة ──
                if price > 0 and price < 1e-9:
                    _log(f"[AutoHeal] 🚫 {sym} سعر={price:.3e} < 1e-9 — عملة ميتة، إغلاق مباشر")
                    try:
                        self.db.close_trade(t["id"], price, 0, "dead_coin_autoheal", 0, 0)
                    except Exception:
                        pass
                    continue

                # ✅ استخدم free + used (الكميات المقيدة بأوردرات مفتوحة)
                free_qty = float(bal.get(base, {}).get("free", 0))
                used_qty = float(bal.get(base, {}).get("used", 0))
                qty   = free_qty + used_qty
                val   = qty * price

                # ✅ إذا كان هناك أوردر TP1 مفتوح على البورصة → لا تُغلق الصفقة أبداً
                tp1_id = t.get("tp1_order_id", "") or ""
                if tp1_id:
                    try:
                        status = self.ex.order_status(sym, tp1_id)
                        if status in ("open", "partially_filled"):
                            _log(f"[AutoHeal] ✋ {sym}: أوردر TP1 مفتوح ({tp1_id[:8]}) → لا تُغلق")
                            # استمر في استرجاع الصفقة بغض النظر عن الكمية
                            qty = max(qty, float(t.get("filled_qty", 0)))
                            val = qty * price
                    except Exception:
                        pass

                if val < cap_per_slot * 0.30 and not tp1_id:
                    self.db.close_trade(t["id"], price or float(t.get("entry_price", 0)),
                                        0, "heal_dust", 0, 0)
                    actions.append(f"🧹 {sym}: أتربة (${val:.2f}) → أُغلق")
                    continue

                sl    = float(t.get("sl_price", 0))
                entry = float(t.get("entry_price", 0))
                tp1   = float(t.get("tp1_price", 0))
                if sl <= 0 and entry > 0:
                    sl = entry * (1 - self.cfg.s1_sl_pct / 100)
                # ── فحص صحة SL/TP — إذا كانت مكسورة أو غير منطقية نُصلحها ──
                if entry > 0 and price > 0:
                    sl_pct  = abs(sl - entry) / entry if entry > 0 else 0
                    tp1_pct = abs(tp1 - entry) / entry if entry > 0 else 0
                    if (sl <= 0 or tp1 <= 0) or (not bool(t.get('partial1_done', False)) and (sl_pct < 0.001 or tp1_pct < 0.001 or sl >= price or tp1 <= entry)):
                        old_sl, old_tp1 = sl, tp1
                        sl  = price * (1 - self.cfg.s1_sl_pct / 100)
                        tp1 = price * (1 + self.cfg.s1_tp1_pct / 100)
                        _log(f"[AutoHeal] 🔧 {sym}: SL/TP مكسور (SL={old_sl:.6g} TP={old_tp1:.6g}) → أُعيد حساب SL={sl:.6g} TP={tp1:.6g}")

                # ── مراجعة الأهداف: هل لا تزال منطقية؟ ──
                review = self._review_targets(sym, entry, price, sl, tp1,
                                              t.get("strategy", "S3"), tp1_id)
                if review["sl"] != sl or review["tp1"] != tp1:
                    _log(f"[AutoHeal] 🎯 {sym}: تعديل أهداف — {review['note']}")
                    sl  = review["sl"]
                    tp1 = review["tp1"]
                    # حفظ الأهداف المُحدَّثة في DB
                    try:
                        self.db.update_targets(t["id"], sl, tp1)
                    except Exception:
                        pass  # update_targets ستُضاف لاحقاً إذا لزم
                else:
                    _log(f"[AutoHeal] 🎯 {sym}: {review['note']}")

                # ✅ استرجاع partial1_done و partial2_done و remaining_qty من DB
                db_partial1  = bool(t.get("partial1_done", False))
                db_partial2  = bool(t.get("partial2_done", False))
                db_remaining = float(t.get("remaining_qty", 0))
                restored_remaining = db_remaining if db_remaining > 0 else float(t.get("filled_qty", qty))

                state = SlotState(
                    symbol=sym, strategy=t.get("strategy", "S1"),
                    signal_source=t.get("signal_source", "scan"),
                    entry_price=entry, filled_qty=float(t.get("filled_qty", qty)),
                    remaining_qty=restored_remaining, capital=float(t.get("capital_usd", cap_per_slot)),
                    sl_price=sl, tp1_price=tp1,
                    tp2_price=float(t.get("tp2_price", 0)), tp3_price=float(t.get("tp3_price", 0)),
                    tp1_order_id=t.get("tp1_order_id", "") or "",
                    db_trade_id=t["id"], highest_price=price,
                    partial1_done=db_partial1,
                    partial2_done=db_partial2,
                    # ✅ استرجع وقت الفتح الحقيقي — وإلا يُصفَّر عدّاد الـ48h عند كل إعادة تشغيل
                    opened_at=(t["opened_at"].timestamp() if t.get("opened_at") else time.time()),
                    realized_usd=float(t.get("realized_usd") or 0),
                )
                self.slots.occupy(state)
                actions.append(f"♻️ {sym}: استُرجع (${val:.2f} @ SL={sl:.6g} TP1={tp1:.6g})")

                # إعادة وضع TP1 order إذا لم يكن موجوداً
                tp1_id = t.get("tp1_order_id", "") or ""
                tp1_price = float(t.get("tp1_price", 0))
                if not tp1_id and tp1_price > 0 and qty > 0 and not db_partial1:
                    _log(f"[AutoHeal] 🔁 إعادة وضع TP1 لـ {sym} qty={qty:.6f} @ {tp1_price:.6g}")
                    try:
                        # ألغِ أي أوردرات بيع مفتوحة لهذا الرمز لتحرير الكمية المحجوزة
                        try:
                            open_orders = self.ex.exchange.fetch_open_orders(sym)
                            sell_orders = [o for o in (open_orders or []) if o.get("side") == "sell"]
                            for so in sell_orders:
                                soid = str(so.get("id", ""))
                                if soid:
                                    self.ex.exchange.cancel_order(soid, sym)
                                    _log(f"[AutoHeal] 🧹 ألغى أوردر بيع قديم {sym} #{soid[:8]}")
                        except Exception as co_e:
                            _log(f"[AutoHeal] cancel_open: {co_e}")

                        new_oid = self.ex.place_limit_sell(sym, qty, tp1_price)
                        if new_oid:
                            self.slots.update(sym, tp1_order_id=new_oid)
                            self.db.update_tp1_order_id(t["id"], new_oid)
                            actions.append(f"📋 {sym}: TP1 order أُعيد وضعه → {new_oid[:8]}")
                            _log(f"[AutoHeal] ✅ TP1 order لـ {sym}: {new_oid}")
                        else:
                            actions.append(f"⚠️ {sym}: TP1 order فشل — Monitor سيعيد المحاولة")
                    except Exception as te:
                        _log(f"[AutoHeal] ❌ TP1 retry {sym}: {te}")

            # تنظيف الغبار: بيع العملات الغبارية غير المسجلة
            for base, qty in freqd.items():
                if base in ("USDT", "USDC"):
                    continue
                sym   = f"{base}/USDT"
                price = self.ex.live_price(sym)
                val   = qty * price
                # إذا كانت قيمة أقل من $1.50 — غبار → بيع فوري (إذا ≥ $1 للحد الأدنى)
                if 0 < val < 1.50 and sym not in db_symbols and sym not in dust_symbols and not self.slots.get(sym):
                    if val >= 1.0:  # MEXC يشترط $1 كحد أدنى للبيع
                        sold = False
                        try:
                            prec_qty = float(self.ex.exchange.amount_to_precision(sym, qty * 0.99))
                            if prec_qty > 0:
                                self.ex.exchange.create_market_sell_order(sym, prec_qty)
                                actions.append(f"🧹 {sym}: غبار (${val:.2f}) → بيع تلقائي")
                                _log(f"[AutoHeal] 🧹 Dust sell {sym} qty={prec_qty:.6f} val=${val:.2f}")
                                sold = True
                        except Exception as de:
                            _log(f"[AutoHeal] ⚠️ Dust sell {sym}: {de}")
                        # إذا فشل البيع → سجّل كـ DUST في DB مغلقة فوراً لتجنب تكرار المحاولات
                        if not sold:
                            try:
                                dust_id = self.db.upsert_trade(sym, "DUST", price, qty, val,
                                                     price * 0.5, price * 2.0, price * 2.5, price * 3.0,
                                                     ai_verdict="dust_unsellable")
                                if dust_id:
                                    self.db.close_trade(dust_id, price, 0, "dust_unsellable", 0, 0)
                                _log(f"[AutoHeal] 📌 {sym}: غبار غير قابل للبيع → سُجّل وأُغلق كـ DUST")
                                actions.append(f"📌 {sym}: غبار (${val:.2f}) → DUST مُغلق في DB")
                            except Exception as dbe:
                                _log(f"[AutoHeal] ⚠️ DUST DB {sym}: {dbe}")
                    else:
                        # غبار < $1 ولا يمكن بيعه → محاولة تحويله لـ MX عبر MEXC Convert
                        converted = False
                        try:
                            if time.time() < getattr(self, '_dust_conv_off_until', 0):
                                raise RuntimeError('معطّل مؤقتاً')
                            # MEXC تدعم تحويل الغبار لـ MX عبر API الخاص
                            # المسار الرسمي: POST /api/v3/capital/convert (وليس /convert/dust)
                            import urllib.request as _ur2, urllib.parse as _up2
                            import hmac as _hmac, hashlib as _hs
                            ts_ms = int(time.time() * 1000)
                            asset_name = base  # e.g. "SHIB"
                            params_str = f"asset={asset_name}&timestamp={ts_ms}"
                            sig = _hmac.new(
                                self.cfg.mexc_api_secret.encode(),
                                params_str.encode(), _hs.sha256
                            ).hexdigest()
                            convert_url = (
                                f"https://api.mexc.com/api/v3/capital/convert"
                                f"?{params_str}&signature={sig}"
                            )
                            req = _ur2.Request(convert_url, method="POST")
                            req.add_header("X-MEXC-APIKEY", self.cfg.mexc_api_key)
                            req.add_header("Content-Type", "application/json")
                            with _ur2.urlopen(req, timeout=8) as resp:
                                resp_data = _json.loads(resp.read())
                                if resp_data.get("totalTransferedAmount"):
                                    mx_got = resp_data.get("totalTransferedAmount", 0)
                                    _log(f"[AutoHeal] 🔄 {sym}: غبار (${val:.3f}) → تحوّل لـ {mx_got} MX")
                                    actions.append(f"🔄 {base}: غبار→MX ({mx_got} MX)")
                                    converted = True
                        except Exception as conv_e:
                            if "معطّل مؤقتاً" not in str(conv_e):
                                self._dust_conv_fails = getattr(self, '_dust_conv_fails', 0) + 1
                                _body = ""
                                try:
                                    _body = conv_e.read().decode()[:150]
                                except Exception:
                                    pass
                                _log(f"[AutoHeal] ⚠️ تحويل غبار {base} لـ MX فشل: {conv_e} {_body}")
                                if self._dust_conv_fails >= 3:
                                    self._dust_conv_off_until = time.time() + 6 * 3600
                                    self._dust_conv_fails = 0
                                    _log("[AutoHeal] ⏸ تحويل الغبار لـ MX معطّل 6 ساعات (يفشل باستمرار)")

                        if not converted:
                            try:
                                dust_id = self.db.upsert_trade(sym, "DUST", price, qty, val,
                                                     price * 0.5, price * 2.0, price * 2.5, price * 3.0,
                                                     ai_verdict="dust_too_small")
                                if dust_id:
                                    self.db.close_trade(dust_id, price, 0, "dust_too_small", 0, 0)
                                _log(f"[AutoHeal] 📌 {sym}: غبار (${val:.3f}) < $1 → لا يمكن تحويله، سُجّل DUST")
                                actions.append(f"📌 {sym}: غبار (${val:.3f}) → DUST في DB")
                            except Exception as dbe:
                                _log(f"[AutoHeal] ⚠️ {sym}: غبار (${val:.3f}) < $1 — لا يمكن بيعه (MEXC)")
                    continue
                if val < cap_per_slot * 0.20:
                    continue
                if 0 < price < 1e-9:
                    _log(f"[AutoHeal] 🚫 {sym}: سعر={price:.3e} < 1e-9 — عملة ميتة، لا نُسجّل")
                    continue
                if sym in db_symbols or sym in dust_symbols or self.slots.get(sym):
                    continue
                # ── فحص إضافي: هل أُغلقت هذه العملة حديثاً (< 2 ساعة) بأي سبب؟ ──
                try:
                    recent_close = self.db.execute(
                        "SELECT id FROM trades WHERE symbol=%s AND closed_at > NOW() - INTERVAL '2 hours' LIMIT 1",
                        (sym,), fetch=True
                    )
                    if recent_close:
                        _log(f"[AutoHeal] ⏳ {sym}: أُغلقت مؤخراً → لا نُعيد تسجيلها")
                        continue
                except Exception:
                    pass
                # ── فحص: هل القيمة الفعلية على البورصة كافية للتداول؟ ──
                if val < 2.0:
                    _log(f"[AutoHeal] 🚫 {sym}: قيمة=${val:.2f} < $2 → غبار، لا نُسجّل")
                    continue
                entry_est = price
                sl  = price * (1 - self.cfg.s1_sl_pct / 100)
                tp1 = price * (1 + self.cfg.s1_tp1_pct / 100)
                trade_id = self.db.upsert_trade(sym, "RESTORED", entry_est, qty, val,
                                                sl, tp1, tp1*1.05, tp1*1.10)
                state = SlotState(
                    symbol=sym, strategy="RESTORED", entry_price=entry_est,
                    filled_qty=qty, remaining_qty=qty, capital=val,
                    sl_price=sl, tp1_price=tp1, db_trade_id=trade_id, highest_price=price,
                )
                self.slots.occupy(state)
                actions.append(f"📋 {sym}: رصيد ${val:.2f} غير مسجل → أُضيف")

            _log(f"[AutoHeal] ✅ {len(actions)} إجراء | slots={self.slots.used}")
        except Exception as e:
            _log(f"[AutoHeal] ❌ {e}")
        return actions

    def _review_targets(self, sym: str, entry: float, current_price: float,
                         old_sl: float, old_tp1: float, strategy: str, tp1_id: str) -> dict:
        """
        يُعيد تقييم أهداف الصفقة المستعادة:
        - يحسب ATR الحالي من بيانات حديثة
        - إذا كان TP1 مُحقَّقاً فعلاً → يُعدّل SL للتعادل (breakeven)
        - إذا كان TP1 لا يزال قابلاً للتحقيق → يحتفظ به أو يُعدّله
        - إذا كان TP1 بعيداً جداً عن الواقع → يُعيد حسابه
        يُعيد: {sl, tp1, note}
        """
        try:
            from main import Strategy  # استخدام Strategy.calc_targets
        except Exception:
            pass

        result = {"sl": old_sl, "tp1": old_tp1, "note": "unchanged"}

        try:
            # حساب ATR الحالي من OHLCV
            atr_pct = 0.0
            try:
                df = self.ex.fetch_ohlcv(sym, "1h", 50)
                if df is not None and len(df) >= 10:
                    hi, lo, cl = df["high"].values, df["low"].values, df["close"].values
                    tr = [max(hi[i]-lo[i], abs(hi[i]-cl[i-1]), abs(lo[i]-cl[i-1]))
                          for i in range(1, len(cl))]
                    atr = sum(tr[-14:]) / min(14, len(tr))
                    atr_pct = round((atr / cl[-1]) * 100, 3)
            except Exception:
                pass
            if atr_pct <= 0:
                atr_pct = 2.5

            sl_pct  = max(1.5, min(6.0, atr_pct * 1.2))
            tp1_pct_min = sl_pct * 2.0  # RR 2:1

            # ─── حالة 1: TP1 order مفتوح على البورصة → لا تُغيّر tp1
            if tp1_id:
                # فقط تحقق أن SL لا يزال منطقياً (لم ينهار السعر)
                if old_sl > 0 and current_price < old_sl * 1.02:
                    # السعر قرب SL أو تحته → SL قديم ولا يزال صالح، لا تحرك
                    result["note"] = f"TP1 order مفتوح، SL={old_sl:.6g} صالح"
                return result

            # ─── حالة 2: TP1 تم تحقيقه (current_price > old_tp1) → رفع SL للتعادل
            if old_tp1 > 0 and current_price >= old_tp1 * 0.98:
                new_sl = entry * 1.001  # breakeven + 0.1%
                result["sl"]   = new_sl
                result["tp1"]  = old_tp1  # احتفظ بـ TP1 الأصلي
                result["note"] = f"✅ TP1 مُحقَّق → SL رُفع للتعادل {new_sl:.6g}"
                return result

            # ─── حالة 3: TP1 لا يزال أمامنا — هل هو قابل للتحقيق؟
            if old_tp1 > 0:
                tp1_dist_pct = (old_tp1 - current_price) / current_price * 100
                # إذا بعيد جداً (> 3× ATR) → أعد حسابه بناءً على ATR الحالي
                if tp1_dist_pct > atr_pct * 3:
                    new_tp1_pct = max(tp1_pct_min, atr_pct * 1.5)
                    new_tp1 = current_price * (1 + new_tp1_pct / 100)
                    new_sl  = current_price * (1 - sl_pct / 100)
                    # لكن لا نرفع SL فوق نقطة الدخول إذا لم نحقق TP بعد
                    new_sl = min(new_sl, entry * 0.99)
                    result["sl"]   = max(old_sl, new_sl)  # لا نخفض SL أبداً
                    result["tp1"]  = new_tp1
                    result["note"] = f"♻️ TP1 بعيد ({tp1_dist_pct:.1f}%) → أُعيد حسابه: {new_tp1:.6g}"
                    return result

                # TP1 معقول → احتفظ بالأهداف القديمة، فقط تحقق من SL
                if old_sl > 0:
                    # لا تخفض SL إذا كان منطقياً
                    min_sl = current_price * (1 - sl_pct / 100)
                    if old_sl < min_sl * 0.5:  # SL قديم متدنٍ جداً → رفعه قليلاً
                        result["sl"]   = min_sl
                        result["note"] = f"SL رُفع من {old_sl:.6g} إلى {min_sl:.6g}"
                    else:
                        result["note"] = f"TP1={old_tp1:.6g} قابل للتحقيق ({tp1_dist_pct:.1f}% متبقٍ)"

        except Exception as e:
            _log(f"[AutoHeal] ⚠️ _review_targets {sym}: {e}")

        return result

    def _calc_capital(self) -> float:
        if self.cfg.capital > 0:
            return self.cfg.capital
        # في AutoHeal: استخدام إجمالي الرصيد المقدر
        return self.cfg.capital_per_trade


# ══════════════════════════════════════════════════════════════
# TELEGRAM COMMAND HANDLER — /check <SYMBOL>
# ══════════════════════════════════════════════════════════════
class TelegramCommandHandler:
    """
    يستقبل أوامر من Telegram عبر polling ويُنفّذها:
    /check TLM  → يفحص العملة بكل الأدوات ويُرسل تقريراً
    /check TLM/USDT → نفسه
    /status     → حالة البوت هذا الشهر
    /status N   → إحصاءات آخر N يوم (مثال: /status 7)
    /slots      → تفاصيل الصفقات المفتوحة
    """
    POLL_URL = "https://api.telegram.org/bot{token}/getUpdates"
    SEND_URL = "https://api.telegram.org/bot{token}/sendMessage"

    def __init__(self, cfg: Config, ex: Executor, slots: SlotManager,
                 db: TradeDB, strategy: "StrategyEngine", monitor=None):
        self.cfg      = cfg
        self.ex       = ex
        self.slots    = slots
        self.db       = db
        self.strategy = strategy
        self.monitor  = monitor   # TradeMonitor — يُضاف بعد الإنشاء إن لزم
        self._offset  = 0
        self._running = False

    async def start(self, session: aiohttp.ClientSession):
        """يبدأ polling الأوامر من Telegram"""
        self._running = True
        _log("[TGCmd] 🤖 بدأ استقبال الأوامر...")
        poll_count = 0
        while self._running:
            try:
                poll_count += 1
                if poll_count % 60 == 0:  # كل 5 دقائق تقريباً
                    _log(f"[TGCmd] 💓 polling #{poll_count} يعمل")
                await self._poll(session)
            except asyncio.CancelledError:
                _log("[TGCmd] 🛑 إلغاء")
                break
            except Exception as e:
                _log(f"[TGCmd] ⚠️ poll loop: {type(e).__name__}: {e}")
            await asyncio.sleep(5)  # polling كل 5 ثانية

    def stop(self):
        self._running = False

    async def _poll(self, session: aiohttp.ClientSession):
        url = self.POLL_URL.format(token=self.cfg.telegram_token)
        params = {"offset": self._offset, "timeout": 4, "limit": 10,
                  "allowed_updates": ["message"]}
        try:
            async with session.get(url, params=params,
                                   timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    _log(f"[TGCmd] ⚠️ poll HTTP {r.status}")
                    return
                data = await r.json()
                updates = data.get("result", [])
                if updates:
                    _log(f"[TGCmd] 📨 {len(updates)} رسالة جديدة")
                for upd in updates:
                    self._offset = upd["update_id"] + 1
                    msg = upd.get("message", {})
                    chat_id = str(msg.get("chat", {}).get("id", ""))
                    text    = msg.get("text", "").strip()
                    _log(f"[TGCmd] 📩 from={chat_id} text={text!r}")
                    # فقط من المستخدم المصرّح
                    if chat_id != str(self.cfg.telegram_chat_id):
                        _log(f"[TGCmd] ⛔ chat_id غير مصرح: {chat_id}")
                        continue
                    if text:
                        await self._handle(session, chat_id, text)
        except Exception as e:
            _log(f"[TGCmd] ❌ poll error: {e}")

    async def _handle(self, session: aiohttp.ClientSession, chat_id: str, text: str):
        """يُعالج الأمر ويُرسل الرد"""
        cmd = text.split()[0].lower().split("@")[0]  # /check@botname → /check
        args = text.split()[1:]

        if cmd == "/check" and args:
            sym_input = args[0].upper().replace("-", "/")
            if "/" not in sym_input:
                sym_input = f"{sym_input}/USDT"
            await self._cmd_check(session, chat_id, sym_input)

        elif cmd == "/status":
            days = None
            if args:
                try:
                    days = int(args[0])
                except ValueError:
                    pass
            await self._cmd_status(session, chat_id, days=days)

        elif cmd == "/slots":
            await self._cmd_slots(session, chat_id)

        elif cmd == "/close":
            if args:
                sym_input = args[0].upper().replace("-", "/")
                if "/" not in sym_input:
                    sym_input = f"{sym_input}/USDT"
                await self._cmd_close(session, chat_id, sym_input)
            else:
                await self._send(session, chat_id,
                    "⚠️ استخدم: /close BNB\nمثال: /close BNB أو /close XEP")

        elif cmd == "/watch" and args:
            sym_input = args[0].upper().replace("-", "/")
            if "/" not in sym_input:
                sym_input = f"{sym_input}/USDT"
            await self._cmd_watch(session, chat_id, sym_input)

        elif cmd == "/unwatch" and args:
            sym_input = args[0].upper().replace("-", "/")
            if "/" not in sym_input:
                sym_input = f"{sym_input}/USDT"
            self.db.watchlist_remove(sym_input)
            await self._send(session, chat_id, f"🗑 <b>{sym_input}</b> أُزيلت من قائمة المراقبة.")

        elif cmd == "/watchlist":
            await self._cmd_watchlist(session, chat_id)

        elif cmd == "/report":
            _log(f"[TGCmd] 📊 /report طُلب من {chat_id}")
            await self._send(session, chat_id, "📊 جاري إعداد التقرير اليومي...")
            try:
                await asyncio.wait_for(self._send_daily_report(session), timeout=30)
            except asyncio.TimeoutError:
                _log("[DailyReport] ❌ timeout بعد 30 ثانية")
                await self._send(session, chat_id, "❌ انتهت المهلة — تعذّر جلب البيانات")

        elif cmd == "/pnl":
            _log(f"[TGCmd] 💰 /pnl طُلب من {chat_id}")
            await self._send(session, chat_id, "💰 جاري استخراج سجل الصفقات الكامل...")
            try:
                rows = self.db.execute("""
                    SELECT symbol, entry_price, exit_price, filled_qty as qty,
                           net_pnl_usd, net_pnl_pct, exit_type,
                           opened_at, closed_at
                    FROM trades
                    WHERE exit_price IS NOT NULL
                    ORDER BY closed_at DESC
                    LIMIT 100
                """, fetch=True) or []
                if not rows:
                    await self._send(session, chat_id, "📭 لا توجد صفقات مغلقة حتى الآن.")
                else:
                    total_pnl   = sum(float(r.get("net_pnl_usd") or 0) for r in rows)
                    wins        = [r for r in rows if float(r.get("net_pnl_usd") or 0) > 0]
                    losses      = [r for r in rows if float(r.get("net_pnl_usd") or 0) < 0]
                    total_inv   = sum(float(r.get("entry_price") or 0) * float(r.get("qty") or 0) for r in rows)
                    pnl_pct_tot = (total_pnl / total_inv * 100) if total_inv > 0 else 0

                    lines = [
                        f"📊 <b>سجل الصفقات الكاملة ({len(rows)} صفقة)</b>\n",
                        f"💰 إجمالي الربح/الخسارة: <b>${total_pnl:+.2f}</b> ({pnl_pct_tot:+.2f}%)",
                        f"✅ رابحة: {len(wins)} | ❌ خاسرة: {len(losses)}",
                        f"🎯 نسبة الفوز: {len(wins)/len(rows)*100:.0f}%\n",
                        "─" * 28,
                    ]
                    for r in rows:
                        pnl_u = float(r.get("net_pnl_usd") or 0)
                        pnl_p = float(r.get("net_pnl_pct") or 0)
                        ico   = "✅" if pnl_u > 0 else ("🛑" if pnl_u < 0 else "⚪")
                        sym   = r.get("symbol","").replace("/USDT","")
                        reason = r.get("exit_type","")[:8]
                        dt = str(r.get("closed_at",""))[:10]
                        lines.append(f"{ico} <b>{sym}</b> {pnl_u:+.2f}$ ({pnl_p:+.1f}%) [{reason}] {dt}")

                    # إرسل على دفعات (Telegram حد 4096 حرف)
                    msg = "\n".join(lines)
                    chunks = [msg[i:i+3800] for i in range(0, len(msg), 3800)]
                    for chunk in chunks:
                        await self._send(session, chat_id, chunk)
            except Exception as e:
                _log(f"[TGCmd] /pnl error: {e}")
                await self._send(session, chat_id, f"❌ خطأ: {e}")

        elif cmd == "/missed":
            try:
                days = int(args[0]) if args else 1
                hit = float(os.environ.get("MISSED_HIT_PCT", "10"))
                rows = self.db.execute(
                    "SELECT m.symbol, m.first_pct, m.first_price, m.max_pct, m.max_price, m.vol, "
                    "(SELECT COUNT(*) FROM trades t WHERE t.symbol=m.symbol AND t.opened_at > m.first_seen - INTERVAL '36 hours' "
                    " AND t.strategy NOT IN ('DUST','RESTORED')) AS traded, "
                    "(SELECT reason FROM shadow_signals s WHERE s.symbol=m.symbol AND s.created_at > m.first_seen - INTERVAL '2 hours' "
                    " GROUP BY reason ORDER BY COUNT(*) DESC LIMIT 1) AS why "
                    "FROM missed_movers m WHERE m.day >= (NOW() AT TIME ZONE 'UTC')::date - %s::int "
                    "AND m.max_pct >= %s ORDER BY m.max_pct DESC",
                    (days - 1, hit), fetch=True) or []
                rows = [dict(r) if not isinstance(r, dict) else r for r in rows]
                if not rows:
                    await self._send(session, chat_id, "لا بيانات بعد — التدقيق يحتاج وقتاً للتجميع.")
                else:
                    total = len(rows)
                    traded = sum(1 for r in rows if int(r["traded"] or 0) > 0)
                    early = [r for r in rows if float(r["first_pct"]) <= 5]
                    late = [r for r in rows if float(r["first_pct"]) >= 8]
                    lines = [f"🔍 <b>الفرص الفائتة — آخر {days} يوم</b>",
                             f"عملات وصلت +{hit:.0f}%+ (حجم ≥ $5M): {total}",
                             f"دخلناها: {traded} | رصدناها مبكراً (≤5%): {len(early)} | متأخر (≥8%): {len(late)}",
                             "━━━━━━━━━━━━━━━━━━━━"]
                    for r in rows[:12]:
                        fp = float(r["first_price"] or 0); mp = float(r["max_price"] or 0)
                        pot = (mp / fp - 1) * 100 if fp > 0 else 0
                        tag = "✅ دخلنا" if int(r["traded"] or 0) > 0 else f"❌ {r['why'] or 'لم تُرصد كإشارة'}"
                        lines.append(f"• {r['symbol'].split('/')[0]}: بدأ {float(r['first_pct']):.1f}% → قمة {float(r['max_pct']):.1f}% "
                                     f"(بعد الرصد +{pot:.1f}%) | {tag}")
                    lines.append("━━━━━━━━━━━━━━━━━━━━")
                    lines.append("«بدأ» = أول مرة تجاوزت +3% بحجم كافٍ. «بعد الرصد» = الربح الممكن لو دخلنا حينها.")
                    await self._send(session, chat_id, "\n".join(lines))
            except Exception as e:
                _log(f"[TGCmd] /missed error: {e}")
                await self._send(session, chat_id, f"❌ خطأ: {e}")

        elif cmd == "/shadow":
            try:
                rows = self.db.execute(
                    "SELECT reason, COUNT(*) n, "
                    "ROUND(AVG((p4h-price0)/price0*100)::numeric,2) a4, "
                    "ROUND(100.0*AVG(CASE WHEN p4h>price0*1.03 THEN 1 ELSE 0 END)::numeric,0) up3, "
                    "ROUND(100.0*AVG(CASE WHEN p4h<price0*0.97 THEN 1 ELSE 0 END)::numeric,0) dn3, "
                    "ROUND(100.0*AVG(CASE WHEN p4h>price0*1.02 THEN 1 ELSE 0 END)::numeric,0) up2, "
                    "ROUND(100.0*AVG(CASE WHEN p4h<price0*0.98 THEN 1 ELSE 0 END)::numeric,0) dn2 "
                    "FROM shadow_signals WHERE p4h IS NOT NULL AND price0>0 GROUP BY reason ORDER BY n DESC",
                    fetch=True) or []
                lines = ["👻 <b>الإشارات المرفوضة — ماذا حدث بعد 4 ساعات</b>\n━━━━━━━━━━━━━━━━━━━━"]
                ex_lines = []
                for r in rows:
                    if str(r["reason"]).startswith("exit_"):
                        ex_lines.append(f"• <b>{str(r['reason'])[5:]}</b>: {r['n']} خروج | متوسط السعر بعده {float(r['a4'] or 0):+.2f}% | "
                                        f"ارتفع>2% (خرجنا مبكراً): {int(r['up2'] or 0)}% | هبط>2% (وفّر علينا): {int(r['dn2'] or 0)}%")
                        continue
                    lines.append(f"• <b>{r['reason']}</b>: {r['n']} إشارة | متوسط {float(r['a4'] or 0):+.2f}% | "
                                 f"ارتفعت>3%: {int(r['up3'] or 0)}% | هبطت>3%: {int(r['dn3'] or 0)}%")
                if not rows:
                    lines.append("لا بيانات بعد (تحتاج 4 ساعات على الأقل).")
                else:
                    lines.append("\nإذا كانت «هبطت» أكثر من «ارتفعت» فالبوابة تحمينا.")
                if ex_lines:
                    lines.append("\n🚪 <b>بعد الخروج (هل كان خروجنا صحيحاً؟)</b>")
                    lines += ex_lines
                    lines.append("سالب = السعر هبط بعد خروجنا (الخروج وفّر علينا). موجب = ارتفع (خرجنا مبكراً).")
                await self._send(session, chat_id, "\n".join(lines))
            except Exception as e:
                await self._send(session, chat_id, f"❌ خطأ: {e}")

        elif cmd == "/analyze":
            try:
                import json as _json
                days = int(args[0]) if args else 14
                rows = self.db.execute(
                    "SELECT strategy, exit_type, net_pnl_usd, net_pnl_pct, notes, "
                    "EXTRACT(EPOCH FROM (closed_at-opened_at))/60 AS mins "
                    "FROM trades WHERE closed_at > NOW() - (%s || ' days')::interval "
                    "AND strategy NOT IN ('DUST','RESTORED') AND net_pnl_usd IS NOT NULL "
                    "AND COALESCE(exit_type,'') NOT LIKE 'dust%%' "
                    "AND COALESCE(exit_type,'') NOT IN ('heal_dust','dead_coin_autoheal')",
                    (str(days),), fetch=True) or []
                rows = [dict(r) if not isinstance(r, dict) else r for r in rows]
                if not rows:
                    await self._send(session, chat_id, "لا بيانات كافية.")
                else:
                    W = [r for r in rows if float(r["net_pnl_usd"]) > 0]
                    L = [r for r in rows if float(r["net_pnl_usd"]) <= 0]
                    def _avg(xs, k):
                        v = [x[k] for x in xs if x.get(k) is not None]
                        return sum(v)/len(v) if v else None
                    def _snaps(xs):
                        out = []
                        for x in xs:
                            try:
                                d = _json.loads(x.get("notes") or "{}")
                                if d: out.append(d)
                            except Exception:
                                pass
                        return out
                    sw, sl_ = _snaps(W), _snaps(L)
                    lines = [f"🔬 <b>تحليل الصفقات — آخر {days} يوم</b>",
                             f"رابحة {len(W)} | خاسرة {len(L)} | صافي ${sum(float(r['net_pnl_usd']) for r in rows):+.2f}",
                             "━━━━━━━━━━━━━━━━━━━━"]
                    # أسباب الخروج
                    by_exit = {}
                    for r in rows:
                        e = r.get("exit_type") or "?"
                        t = by_exit.setdefault(e, [0, 0.0])
                        t[0] += 1; t[1] += float(r["net_pnl_usd"])
                    lines.append("<b>حسب سبب الخروج:</b>")
                    for e, (n, p) in sorted(by_exit.items(), key=lambda kv: kv[1][1]):
                        lines.append(f"• {e}: {n} | ${p:+.2f}")
                    # مدة الخسائر والأرباح
                    lines.append(f"\n⏱ متوسط مدة: رابحة {(_avg(W,'mins') or 0):.0f}د | خاسرة {(_avg(L,'mins') or 0):.0f}د")
                    # مؤشرات الدخول (للصفقات المسجّل لها لقطة)
                    if sw or sl_:
                        lines.append(f"\n<b>مؤشرات الدخول (رابحة {len(sw)} / خاسرة {len(sl_)}):</b>")
                        for k, lab in (("rsi","RSI"),("vol","الحجم×"),("gain","الارتفاع%"),
                                       ("btc1h","BTC 1h"),("btc4h","BTC 4h"),("atr","ATR%"),("fg","F&G")):
                            def m(ss):
                                v = [float(x[k]) for x in ss if x.get(k) is not None]
                                return f"{sum(v)/len(v):.1f}" if v else "-"
                            lines.append(f"• {lab}: رابحة {m(sw)} | خاسرة {m(sl_)}")
                        # نسبة النجاح حسب شرائح RSI والحجم
                        allsn = [(float(r["net_pnl_usd"]) > 0, _json.loads(r["notes"]))
                                 for r in rows if r.get("notes") and str(r["notes"]).startswith("{")]
                        def bucket(key, edges, label):
                            out = []
                            for lo, hi in zip(edges[:-1], edges[1:]):
                                g = [w for w, d in allsn if d.get(key) is not None and lo <= float(d[key]) < hi]
                                if len(g) >= 2:
                                    out.append(f"{lo:g}-{hi:g}: {sum(g)*100//len(g)}% ({len(g)})")
                            if out: lines.append(f"فوز حسب {label}: " + " | ".join(out))
                        bucket("rsi", [0,40,50,60,70,101], "RSI")
                        bucket("vol", [0,1,1.5,2.5,100], "الحجم")
                        bucket("btc4h", [-100,-1,0,1,100], "BTC 4h")
                    else:
                        lines.append("\n(مؤشرات الدخول تُسجَّل للصفقات الجديدة فقط — ستظهر بعد عدة صفقات)")
                    await self._send(session, chat_id, "\n".join(lines))
            except Exception as e:
                _log(f"[TGCmd] /analyze error: {e}")
                await self._send(session, chat_id, f"❌ خطأ: {e}")

        elif cmd == "/strategies":
            try:
                days = int(args[0]) if args else 14
                rows = self.db.execute(
                    "SELECT strategy, COUNT(*) n, "
                    "SUM(CASE WHEN net_pnl_usd>0 THEN 1 ELSE 0 END) w, "
                    "ROUND(SUM(net_pnl_usd)::numeric,2) pnl, "
                    "ROUND(AVG(net_pnl_pct)::numeric,2) avgp "
                    "FROM trades WHERE closed_at > NOW() - (%s || ' days')::interval "
                    "AND strategy NOT IN ('DUST') AND net_pnl_usd IS NOT NULL "
                    "AND COALESCE(exit_type,'') NOT LIKE 'dust%%' AND COALESCE(exit_type,'') NOT IN ('heal_dust','dead_coin_autoheal') "
                    "GROUP BY strategy ORDER BY SUM(net_pnl_usd) DESC",
                    (str(days),), fetch=True) or []
                lines = [f"📊 <b>أداء الاستراتيجيات — آخر {days} يوم</b>\n━━━━━━━━━━━━━━━━━━━━"]
                for r in rows:
                    r = dict(r) if not isinstance(r, dict) else r
                    n = int(r["n"]); w = int(r["w"] or 0)
                    lines.append(f"• <b>{r['strategy']}</b>: {n} صفقة | فوز {w*100//max(n,1)}% | "
                                 f"صافي ${float(r['pnl'] or 0):+.2f} | متوسط {float(r['avgp'] or 0):+.2f}%")
                if not rows:
                    lines.append("لا بيانات.")
                await self._send(session, chat_id, "\n".join(lines))
            except Exception as e:
                _log(f"[TGCmd] /strategies error: {e}")
                await self._send(session, chat_id, f"❌ خطأ: {e}")

        elif cmd == "/help":
            await self._send(session, chat_id,
                "🤖 <b>أوامر البوت:</b>\n"
                "/check TLM — فحص عملة من توصية\n"
                "/watch TLM — أضف للمراقبة (تنبيه عند تحسن الظروف)\n"
                "/unwatch TLM — أزل من المراقبة\n"
                "/watchlist — قائمة العملات تحت المراقبة\n"
                "/pnl — سجل كل الصفقات مع الأرباح والخسائر 💰\n"
                "/strategies [أيام] — أداء كل استراتيجية\n"
                "/analyze [أيام] — تحليل الرابحة مقابل الخاسرة\n"
                "/shadow — هل كانت الإشارات المرفوضة رفضاً صحيحاً\n"
                "/missed [أيام] — الفرص الفائتة: من ارتفع +10% وهل رصدناه مبكراً\n"
                "/report — تقرير يومي فوري (أفضل 20 + مقارنة البوت)\n"
                "/status — حالة هذا الشهر\n"
                "/status N — إحصاءات آخر N يوم (مثال: /status 7)\n"
                "/slots — تفاصيل الصفقات الحالية\n"
                "/close BNB — إغلاق يدوي لصفقة بالرمز 🔴\n"
                "/help — هذه القائمة")

    async def _cmd_check(self, session: aiohttp.ClientSession, chat_id: str, symbol: str):
        """فحص عملة بكل الأدوات المتاحة"""
        await self._send(session, chat_id, f"🔍 جاري فحص <b>{symbol}</b>...")
        try:
            # 1. تحقق من وجود العملة على MEXC
            if symbol not in self.ex.exchange.markets:
                # حاول تحديث السوق
                try:
                    self.ex.exchange.load_markets(reload=True)
                except Exception:
                    pass
            if symbol not in self.ex.exchange.markets:
                await self._send(session, chat_id,
                    f"❌ <b>{symbol}</b> غير متاحة على MEXC للتداول الآن.")
                return

            # 2. جلب البيانات
            price  = self.ex.live_price(symbol)
            ticker = self.ex.exchange.fetch_ticker(symbol)
            change_24h = float(ticker.get("percentage") or 0)
            vol_24h    = float(ticker.get("quoteVolume") or 0)

            # 3. RSI + EMA + MACD
            df1h = self.ex.fetch_ohlcv(symbol, "1h", 50)
            df15 = self.ex.fetch_ohlcv(symbol, "15m", 50)
            rsi_1h = rsi_15 = ema_note = macd_note = "N/A"
            if df1h is not None and len(df1h) >= 26:
                rsi_1h = round(calc_rsi(df1h["close"]), 1)
                ema9  = calc_ema(df1h["close"], 9)
                ema21 = calc_ema(df1h["close"], 21)
                ema_note = "📈 صاعد" if ema9 > ema21 else "📉 هابط"
                ml, ms, mh = calc_macd(df1h["close"])
                macd_dir  = "🟢 صاعد" if mh > 0 else "🔴 هابط"
                macd_note = f"{macd_dir} (hist={mh:.4f})"
            elif df1h is not None and len(df1h) >= 15:
                rsi_1h = round(calc_rsi(df1h["close"]), 1)
                ema9  = calc_ema(df1h["close"], 9)
                ema21 = calc_ema(df1h["close"], 21)
                ema_note = "📈 صاعد" if ema9 > ema21 else "📉 هابط"
            if df15 is not None and len(df15) >= 15:
                rsi_15 = round(calc_rsi(df15["close"]), 1)

            # 4. Volume spike
            vol_note = "N/A"
            vol_ratio = 0
            if df15 is not None and len(df15) >= 20:
                vol_now = float(df15["vol"].iloc[-1])
                vol_avg = float(df15["vol"].iloc[-20:-1].mean())
                vol_ratio = vol_now / vol_avg if vol_avg > 0 else 0
                vol_note = f"×{vol_ratio:.1f} {'🔥' if vol_ratio >= 2 else '🟡' if vol_ratio >= 1.2 else '😴'}"

            # 5. Order Book pressure
            ob_ratio = self.ex.get_orderbook_pressure(symbol)
            ob_note = f"{ob_ratio:.2f} {'✅ شراء' if ob_ratio >= 0.6 else '⚠️ بيع'}"

            # 5b. Bollinger Bands + VWAP + Stoch RSI
            bb_note = stoch_note = vwap_note = "N/A"
            if df1h is not None and len(df1h) >= 20:
                _p = self.ex.live_price(symbol) or price
                bb_u, bb_m, bb_l = calc_bollinger(df1h["close"])
                bb_w = bb_u - bb_l
                bb_b = (_p - bb_l) / bb_w if bb_w > 0 else 0.5
                bb_pos = "🔴 متشبع" if bb_b > 0.9 else "🟡 نطاق وسط" if bb_b > 0.5 else "🟢 قاع"
                bb_note = f"%B={bb_b:.2f} {bb_pos}"

                sk, sd = calc_stoch_rsi(df1h["close"])
                stoch_dir = "🔴 تشبع شرائي" if sk > 80 else "🟢 تشبع بيعي" if sk < 20 else "⚪ محايد"
                stoch_note = f"K={sk:.0f} D={sd:.0f} {stoch_dir}"

                vwap_1h = calc_vwap(df1h)
                if vwap_1h > 0:
                    vwap_diff = (_p - vwap_1h) / vwap_1h * 100
                    vwap_pos  = "✅ فوق VWAP" if vwap_diff >= 0 else "⚠️ تحت VWAP"
                    vwap_note = f"{vwap_pos} ({vwap_diff:+.2f}%)"

            # 6. فحص الاستراتيجيات
            sig_results = []
            for name, checker in [
                ("S4 🔮 Accumulation", self.strategy.check_s4),
                ("S1 RSI Bounce",      self.strategy.check_s1),
                ("S2 Volume Break",    self.strategy.check_s2),
                ("S3 Momentum",        self.strategy.check_s3),
            ]:
                try:
                    r = checker(symbol)
                    if r:
                        sig_results.append(f"✅ <b>{name}</b> — gain={r.get('gain_pct',0):.1f}%")
                    else:
                        sig_results.append(f"⬜ {name}")
                except Exception:
                    sig_results.append(f"⬜ {name}")

            # 7. حكم نهائي
            has_signal = any("✅" in s for s in sig_results)
            rsi_ok = isinstance(rsi_1h, float) and 30 <= rsi_1h <= 68
            rsi_15m_ok = isinstance(rsi_15, float) and rsi_15 <= 72
            vol_ok = "🔥" in vol_note or "🟡" in vol_note   # vol_ratio >= 1.2
            vol_weak = "😴" in vol_note                       # vol_ratio < 1.2
            ob_ok  = ob_ratio >= 0.6
            macd_ok = "🟢" in macd_note if isinstance(macd_note, str) and macd_note != "N/A" else True

            score = sum([has_signal, rsi_ok, ob_ok, macd_ok])  # الحجم شرط إلزامي، لا نقطة
            base_sym = symbol.replace("/USDT", "")

            # الحجم الضعيف يخفض الحكم لكن لا يمنع العرض إذا كانت الإشارات قوية
            if vol_weak and score < 2:
                verdict = (f"🟡 <b>حجم منخفض (×{vol_note.split('×')[1].split(' ')[0] if '×' in vol_note else '?'})</b>\n"
                           f"⚠️ انتظر ارتفاع الحجم قبل الدخول\n"
                           f"👁 راقبها: /watch {base_sym}")
            elif vol_weak and score >= 2:
                verdict = (f"🟡 <b>إشارات جيدة لكن حجم منخفض (×{vol_note.split('×')[1].split(' ')[0] if '×' in vol_note else '?'})</b>\n"
                           f"⚠️ ادخل بحذر أو انتظر تأكيد الحجم\n"
                           f"👁 راقبها: /watch {base_sym}")
            elif not rsi_15m_ok:
                verdict = (f"🟡 <b>RSI 15m متشبع ({rsi_15:.0f})</b> — انتظر تراجعاً\n"
                           f"👁 راقبها: /watch {base_sym}")
            elif score >= 2 and vol_ok:
                verdict = (f"🟢 <b>فرصة جيدة</b> — يستحق الدخول\n"
                           f"👁 أضف للمراقبة: /watch {base_sym}")
            elif score >= 1:
                verdict = (f"🟡 <b>محايد</b> — انتظر تأكيداً إضافياً\n"
                           f"👁 راقبها: /watch {base_sym}")
            else:
                verdict = "🔴 <b>لا تُوصي</b> — الظروف غير مناسبة الآن"

            # 8. بناء الرد
            lines = [
                f"📊 <b>تقرير فحص: {symbol}</b>",
                "━━━━━━━━━━━━━━━━━━━━",
                f"💰 السعر: <code>{price:.6g}</code>",
                f"📈 تغيّر 24h: <code>{change_24h:+.2f}%</code>",
                f"💧 حجم 24h: <code>${vol_24h/1e6:.1f}M</code>",
                "━━━━━━━━━━━━━━━━━━━━",
                f"📐 RSI 1h: <code>{rsi_1h}</code> | RSI 15m: <code>{rsi_15}</code>",
                f"🔀 EMA (9/21): {ema_note}",
                f"📊 MACD (1h): {macd_note}",
                f"🎲 Stoch RSI: {stoch_note}",
                f"📏 Bollinger: {bb_note}",
                f"💧 VWAP (1h): {vwap_note}",
                f"🌊 Volume Spike: {vol_note}",
                f"📚 Order Book: {ob_note}",
                "━━━━━━━━━━━━━━━━━━━━",
                "<b>الاستراتيجيات:</b>",
            ] + sig_results + [
                "━━━━━━━━━━━━━━━━━━━━",
                f"🏁 الحكم: {verdict}",
            ]
            await self._send(session, chat_id, "\n".join(lines))

        except Exception as e:
            _log(f"[TGCmd] /check {symbol}: {e}")
            await self._send(session, chat_id, f"⚠️ خطأ في فحص {symbol}: {str(e)[:100]}")

    async def _cmd_watch(self, session: aiohttp.ClientSession, chat_id: str, symbol: str):
        """يضيف عملة لقائمة المراقبة"""
        self.db.watchlist_add(symbol, note="مضافة يدوياً")
        await self._send(session, chat_id,
            f"👁 <b>{symbol}</b> أُضيفت لقائمة المراقبة\n"
            f"سأُرسل تنبيهاً عند تحسن الظروف (RSI + حجم)\n"
            f"تُحذف تلقائياً بعد 24 ساعة"
        )

    async def _cmd_watchlist(self, session: aiohttp.ClientSession, chat_id: str):
        """يعرض قائمة المراقبة"""
        items = self.db.watchlist_all()
        if not items:
            await self._send(session, chat_id, "📭 قائمة المراقبة فارغة.\nاستخدم /watch SYMBOL لإضافة عملة.")
            return
        lines = ["👁 <b>قائمة المراقبة:</b>", "━━━━━━━━━━━━━━━━━━━━"]
        for row in items:
            sym   = row["symbol"] if isinstance(row, dict) else row[0]
            added = row["added_at"] if isinstance(row, dict) else row[1]
            note  = row["note"] if isinstance(row, dict) else row[4]
            lines.append(f"• <b>{sym}</b> — {note or ''}")
        lines.append("━━━━━━━━━━━━━━━━━━━━")
        lines.append(f"المجموع: {len(items)} عملة | /unwatch SYMBOL للإزالة")
        await self._send(session, chat_id, "\n".join(lines))

    async def daily_report_task(self, session: aiohttp.ClientSession):
        """إرسال تقرير يومي الساعة 8:00 صباحاً (بتوقيت مسقط UTC+4)"""
        _log("[DailyReport] ✅ مهمة التقرير اليومي بدأت")
        while self._running:
            try:
                now_utc = datetime.datetime.utcnow()
                # 8:00 صباحاً مسقط = 4:00 صباحاً UTC
                target_hour = 4  # UTC = مسقط - 4
                next_run = now_utc.replace(hour=target_hour, minute=0, second=0, microsecond=0)
                if now_utc >= next_run:
                    next_run += datetime.timedelta(days=1)
                wait_secs = (next_run - now_utc).total_seconds()
                _log(f"[DailyReport] ⏰ التقرير القادم بعد {wait_secs/3600:.1f} ساعة")
                await asyncio.sleep(wait_secs)
                if self._running:
                    await self._send_daily_report(session)
            except asyncio.CancelledError:
                break
            except Exception as e:
                _log(f"[DailyReport] ⚠️ {e}")
                await asyncio.sleep(3600)

    def _fetch_mexc_top_gainers(self) -> list:
        """
        يجلب أفضل 20 رابح من السوق.
        يجرب Binance أولاً (بيانات كاملة + بدون حجب)
        ثم MEXC كـ fallback.
        يعمل في executor thread (sync).
        """
        import urllib.request, json as _json2

        data = None

        # محاولة 1: Binance public API (أشمل + أسرع + بدون حجب جغرافي)
        try:
            url = "https://api.binance.com/api/v3/ticker/24hr"
            req = urllib.request.Request(url, headers={"User-Agent": "python-bot/1.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = _json2.loads(resp.read())
            _log(f"[DailyReport] Binance API: جلب {len(data)} زوج")
        except Exception as e1:
            _log(f"[DailyReport] Binance فشل ({e1})")

        # محاولة 2: MEXC public endpoint
        if data is None:
            try:
                url = "https://api.mexc.com/api/v3/ticker/24hr"
                req = urllib.request.Request(url, headers={"User-Agent": "python-bot/1.0"})
                with urllib.request.urlopen(req, timeout=20) as resp:
                    data = _json2.loads(resp.read())
                _log(f"[DailyReport] MEXC API: جلب {len(data)} زوج")
            except Exception as e2:
                _log(f"[DailyReport] MEXC فشل ({e2})")

        # محاولة 3: ccxt fetch_tickers لقائمة محدودة
        if data is None:
            _log("[DailyReport] جرب ccxt (قائمة محدودة)...")
            tickers = self.ex.exchange.fetch_tickers([
                "BTC/USDT","ETH/USDT","SOL/USDT","BNB/USDT","XRP/USDT",
                "DOGE/USDT","ADA/USDT","AVAX/USDT","DOT/USDT","LINK/USDT",
                "WIF/USDT","BONK/USDT","SHIB/USDT","PEPE/USDT","SUI/USDT",
                "NEAR/USDT","OP/USDT","ARB/USDT","INJ/USDT","TRX/USDT",
            ])
            # تحويل لنفس صيغة REST
            data = [{
                "symbol": sym.replace("/",""),
                "lastPrice": str(t.get("last") or 0),
                "priceChangePercent": str(t.get("percentage") or 0),
                "quoteVolume": str(t.get("quoteVolume") or 0),
                "highPrice": str(t.get("high") or 0),
                "lowPrice": str(t.get("low") or 0),
            } for sym, t in tickers.items()]
            _log(f"[DailyReport] ccxt: جلب {len(data)} زوج")

        pairs = []
        for t in data:
            sym = t.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            try:
                price  = float(t.get("lastPrice") or 0)
                chg    = float(t.get("priceChangePercent") or 0)
                vol    = float(t.get("quoteVolume") or 0)
                high   = float(t.get("highPrice") or 0)
                low    = float(t.get("lowPrice") or 0)
            except (ValueError, TypeError):
                continue
            # حجم > $1M + ارتفاع > 0.5% + سعر > صفر + ليس stablecoin
            if vol < 1_000_000 or chg < 0.5 or price <= 0:
                continue
            base = sym[:-4]  # حذف USDT
            if base in ("USDC", "USDT", "BUSD", "TUSD", "FDUSD", "DAI", "USD1", "USDP"):
                continue  # تجاهل stablecoins
            # تصفية العقود المضاعفة (Leveraged Tokens): MINIMAXB, QNTB, CYPHB ...
            if (base.endswith("3L") or base.endswith("3S") or
                    base.endswith("UP") or base.endswith("DOWN") or
                    (base.endswith("B") and len(base) > 2 and base[-2].isupper())):
                continue
            pairs.append({
                "symbol": base,
                "price": price,
                "change_pct": chg,
                "volume": vol,
                "high": high,
                "low": low,
            })
        # أفضل 20 بالتغيير — إذا لم يكفِ نعيد بدون حد أدنى للارتفاع
        top = sorted(pairs, key=lambda x: x["change_pct"], reverse=True)[:20]
        if len(top) < 5:
            # السوق هادئ — أُعيد بدون حد أدنى للتغيير
            pairs2 = []
            for t2 in data:
                sym2 = t2.get("symbol", "")
                if not sym2.endswith("USDT"):
                    continue
                base2 = sym2[:-4]
                if base2 in ("USDC", "USDT", "BUSD", "TUSD", "FDUSD", "DAI", "USD1", "USDP"):
                    continue
                try:
                    p2 = float(t2.get("lastPrice") or 0)
                    c2 = float(t2.get("priceChangePercent") or 0)
                    v2 = float(t2.get("quoteVolume") or 0)
                    h2 = float(t2.get("highPrice") or 0)
                    l2 = float(t2.get("lowPrice") or 0)
                except: continue
                if v2 < 1_000_000 or p2 <= 0: continue
                pairs2.append({"symbol": base2, "price": p2, "change_pct": c2,
                               "volume": v2, "high": h2, "low": l2})
            top = sorted(pairs2, key=lambda x: x["change_pct"], reverse=True)[:20]
        return top

    async def _send_daily_report(self, session: aiohttp.ClientSession):
        """يجلب أفضل 20 رابح من MEXC ويُرسل تقريراً مفصلاً"""
        _log("[DailyReport] 📊 بدء جلب التقرير اليومي...")
        try:
            # جلب بيانات 24h عبر endpoint خفيف (urllib — لا يتأثر بـ Railway proxy)
            loop = asyncio.get_event_loop()
            top20 = await asyncio.wait_for(
                loop.run_in_executor(None, self._fetch_mexc_top_gainers),
                timeout=25
            )
            _log(f"[DailyReport] ✅ جلب {len(top20)} عملة رابحة")

            # حفظ في DB
            today = datetime.date.today().isoformat()
            self.db.save_daily_top(today, top20)

            # مقارنة مع فرص البوت
            comparison = self.db.compare_market_vs_bot(today)

            # توقيت التقرير
            now_muscat = datetime.datetime.utcnow() + datetime.timedelta(hours=4)
            time_str = now_muscat.strftime("%H:%M")
            is_morning = 6 <= now_muscat.hour <= 10
            market_note = "" if is_morning else f" ⏰ (فوري — {time_str} مسقط)"

            # بناء الرسالة
            lines = [
                "📈 <b>تقرير السوق اليومي</b>",
                f"📅 {today}{market_note}",
                "━━━━━━━━━━━━━━━━━━━━",
                "🏆 <b>أفضل الأداء خلال 24 ساعة</b>",
                "",
            ]

            has_real_movers = any(abs(c["change_pct"]) >= 1.0 for c in top20)
            if not has_real_movers and not is_morning:
                lines.append("💤 <i>السوق هادئ جداً الآن — البيانات ستكون أوضح صباحاً</i>")
                lines.append("")

            for i, c in enumerate(top20, 1):
                vol_m = c["volume"] / 1_000_000
                chg = c["change_pct"]
                # تنسيق التغيير بشكل واضح
                if chg >= 0.05:
                    chg_str = f"+{chg:.2f}%"
                    arrow = "🟢"
                elif chg <= -0.05:
                    chg_str = f"{chg:.2f}%"
                    arrow = "🔴"
                else:
                    chg_str = "~0.0%"
                    arrow = "⚪"
                lines.append(
                    f"{arrow} {i:2}. <b>{c['symbol']}</b>  "
                    f"<code>{chg_str}</code>  "
                    f"${c['price']:.4g}  "
                    f"[Vol: ${vol_m:.1f}M]"
                )

            # قسم المقارنة
            overlap = comparison.get("overlap", [])
            traded = comparison.get("traded_overlap", [])
            coverage = comparison.get("coverage_pct", 0)
            bot_seen_count = comparison.get("bot_seen", 0)

            lines += [
                "",
                "━━━━━━━━━━━━━━━━━━━━",
                "🤖 <b>أداء البوت مقابل السوق</b>",
            ]

            if bot_seen_count == 0:
                lines.append("ℹ️ البوت لم يُسجّل فرصاً اليوم بعد (يبدأ التسجيل من الآن)")
            else:
                lines += [
                    f"📡 عملات فحصها البوت: <code>{bot_seen_count}</code>",
                    f"🎯 منها في أفضل 20: <code>{len(overlap)} ({coverage}%)</code>",
                    f"💰 دخل فعلياً: <code>{len(traded)}</code>",
                ]
                if overlap:
                    lines.append(f"✅ تقاطع: {', '.join(sorted(overlap)[:10])}")

                # العملات الرابحة التي لم يرَها البوت
                top20_base = {c["symbol"] for c in top20}
                bot_base = {(r["symbol"] if isinstance(r, dict) else r[0]).replace("/USDT","")
                            for r in self.db.get_opportunities_today()}
                missed_good = top20_base - bot_base
                if missed_good:
                    lines.append(f"❌ فاتته: {', '.join(sorted(missed_good)[:8])}")

                # أسباب الرفض لفرص فاتت
                opps_today = self.db.get_opportunities_today()
                skip_reasons: dict = {}
                for r in opps_today:
                    reason = (r["skip_reason"] if isinstance(r, dict) else r[5]) or ""
                    src    = (r["signal_source"] if isinstance(r, dict) else r[2]) or "unknown"
                    if reason:
                        skip_reasons[reason] = skip_reasons.get(reason, 0) + 1
                if skip_reasons:
                    top_reasons = sorted(skip_reasons.items(), key=lambda x: -x[1])[:5]
                    lines.append("\n🔎 <b>أبرز أسباب الرفض اليوم:</b>")
                    reason_labels = {
                        "macd": "MACD هابط",
                        "stoch": "Stoch RSI مشبع",
                        "bollinger": "Bollinger مشبع",
                        "vwap": "السعر تحت VWAP",
                        "ob_ratio": "ضغط بيع قوي",
                        "ema_cross": "EMA هابط",
                        "oi_warning": "خطر OI liquidation",
                        "time_filter": "ساعات ميتة",
                        "btc_bear": "BTC في موجة هبوط",
                        "cooldown": "في فترة cooldown",
                        "repeat_24h": "تكررت أكثر من مرتين اليوم",
                        "ai_reject": "الذكاء الاصطناعي رفضها",
                        "rsi_overbought": "RSI مشبع شراء",
                        "vol_low": "حجم ضعيف",
                        "dust_unsellable": "غبار غير قابل للبيع",
                    }
                    for reason, cnt in top_reasons:
                        label = reason_labels.get(reason, reason)
                        lines.append(f"  • {label}: {cnt}×")

                # مصادر الإشارات — ما الذي أنتج فرصاً؟
                src_counts: dict = {}
                for r in opps_today:
                    src = (r["signal_source"] if isinstance(r, dict) else r[2]) or "scan"
                    src_counts[src] = src_counts.get(src, 0) + 1
                if src_counts:
                    lines.append("\n📡 <b>مصادر الإشارات اليوم:</b>")
                    src_labels = {
                        "top_gainers": "🏆 Top Gainers",
                        "early_movers": "⚡ Early Movers",
                        "new_listing": "🆕 Listing جديد",
                        "volume_spike": "🌊 Volume Spike",
                        "coingecko": "🌐 CoinGecko Trending",
                        "scan": "🔍 فحص دوري",
                        "watchlist": "👁 قائمة مراقبة",
                        "safe_scan": "🛡 SafeScan",
                    }
                    for src, cnt in sorted(src_counts.items(), key=lambda x: -x[1])[:6]:
                        label = src_labels.get(src, src)
                        lines.append(f"  • {label}: {cnt} إشارة")

                if coverage >= 50:
                    lines.append("\n✅ <b>الفلاتر جيدة</b> — البوت يرى أكثر من نصف الفرص")
                elif coverage >= 25:
                    lines.append("\n⚠️ <b>الفلاتر محتاجة مراجعة</b>")
                else:
                    lines.append("\n🔴 <b>الفلاتر صارمة جداً</b> — راجعها")

            # ── إحصائيات الأداء اليومي ──
            try:
                daily_stats = self.db.execute(
                    """SELECT
                         COUNT(*) total,
                         SUM(CASE WHEN net_pnl_usd>0 THEN 1 ELSE 0 END) wins,
                         COALESCE(SUM(net_pnl_usd),0) pnl,
                         COALESCE(AVG(CASE WHEN net_pnl_usd>0 THEN net_pnl_pct END),0) avg_win_pct,
                         COALESCE(AVG(CASE WHEN net_pnl_usd<0 THEN net_pnl_pct END),0) avg_loss_pct,
                         AVG(EXTRACT(EPOCH FROM (closed_at - opened_at))/3600) avg_hours
                       FROM trades
                       WHERE closed_at >= NOW() - INTERVAL '24 hours'
                         AND close_reason NOT IN ('dust_cleanup','dust_too_small','dust_unsellable')""",
                    fetch=True
                )
                if daily_stats:
                    ds = dict(daily_stats[0])
                    total_d = int(ds.get("total") or 0)
                    wins_d  = int(ds.get("wins") or 0)
                    pnl_d   = float(ds.get("pnl") or 0)
                    win_rate_d = round(wins_d / total_d * 100) if total_d else 0
                    avg_win  = float(ds.get("avg_win_pct") or 0)
                    avg_loss = float(ds.get("avg_loss_pct") or 0)
                    avg_hrs  = float(ds.get("avg_hours") or 0)
                    pnl_emoji = "✅" if pnl_d >= 0 else "❌"
                    lines += [
                        "",
                        "━━━━━━━━━━━━━━━━━━━━",
                        "📊 <b>أداء اليوم (24 ساعة)</b>",
                        f"🔢 صفقات مُغلقة: <code>{total_d}</code>  "
                        f"🏆 فائزة: <code>{wins_d}</code>  "
                        f"💔 خاسرة: <code>{total_d - wins_d}</code>",
                        f"🎯 Win Rate: <code>{win_rate_d}%</code>",
                        f"💰 P&L الكلي: {pnl_emoji} <code>${pnl_d:+.2f}</code>",
                    ]
                    if total_d > 0:
                        lines += [
                            f"📈 متوسط ربح الصفقة الفائزة: <code>+{avg_win:.1f}%</code>",
                            f"📉 متوسط خسارة الصفقة الخاسرة: <code>{avg_loss:.1f}%</code>",
                            f"⏱ متوسط مدة الصفقة: <code>{avg_hrs:.1f} ساعة</code>",
                        ]
            except Exception as stats_e:
                _log(f"[DailyReport] ⚠️ إحصائيات: {stats_e}")

            # ── الصفقات المفتوحة حالياً ──
            try:
                open_trades = self.db.get_open_trades()
                if open_trades:
                    lines += [
                        "",
                        "━━━━━━━━━━━━━━━━━━━━",
                        f"🔓 <b>صفقات مفتوحة ({len(open_trades)})</b>",
                    ]
                    for ot in open_trades[:8]:
                        ot_d = dict(ot)
                        sym_s = ot_d.get("symbol","").replace("/USDT","")
                        entry = float(ot_d.get("entry_price") or 0)
                        cap   = float(ot_d.get("capital") or 0)
                        strat = ot_d.get("strategy","?")
                        opened_ts = ot_d.get("opened_at")
                        hrs_open = 0.0
                        if opened_ts:
                            try:
                                hrs_open = (datetime.datetime.utcnow().replace(tzinfo=None)
                                            - opened_ts.replace(tzinfo=None)).total_seconds() / 3600
                            except Exception:
                                pass
                        lines.append(
                            f"  • <b>{sym_s}</b> [{strat}] ${cap:.0f} "
                            f"@ ${entry:.4g}  ⏱{hrs_open:.1f}h"
                        )
            except Exception as ot_e:
                _log(f"[DailyReport] ⚠️ open_trades: {ot_e}")

            await self._send(
                session, self.cfg.telegram_chat_id,
                "\n".join(lines)
            )
            _log(f"[DailyReport] ✅ أُرسل — top20 coverage={coverage}%")

        except Exception as e:
            _log(f"[DailyReport] ❌ {e}")
            import traceback; traceback.print_exc()

    async def open_positions_review_task(self, session: aiohttp.ClientSession):
        """
        مراجعة ساعية للصفقات المفتوحة — ترسل تقريراً كل ساعة عبر Telegram
        يشمل: الربح/الخسارة الحالية، مدة الصفقة، السعر vs Entry، توصية (احتفظ/راقب/خروج)
        """
        _log("[PosReview] ✅ مهمة مراجعة الصفقات المفتوحة بدأت")
        await asyncio.sleep(600)  # انتظر 10 دقائق بعد البدء
        while self._running:
            try:
                await asyncio.sleep(3600)  # كل ساعة
                open_trades = self.db.get_open_trades()
                if not open_trades:
                    continue

                now_utc = datetime.datetime.utcnow()
                now_muscat = now_utc + datetime.timedelta(hours=4)
                lines = [
                    f"🔓 <b>مراجعة الصفقات المفتوحة</b>",
                    f"⏰ {now_muscat.strftime('%H:%M')} مسقط | {len(open_trades)} صفقة",
                    "━━━━━━━━━━━━━━━━━━━━",
                ]

                total_pnl = 0.0
                for ot in open_trades:
                    ot_d = dict(ot)
                    sym     = ot_d.get("symbol", "")
                    entry   = float(ot_d.get("entry_price") or 0)
                    cap     = float(ot_d.get("capital") or 0)
                    strat   = ot_d.get("strategy", "?")
                    sl      = float(ot_d.get("sl_price") or 0)
                    tp1     = float(ot_d.get("tp1_price") or 0)
                    opened_ts = ot_d.get("opened_at")
                    qty     = float(ot_d.get("filled_qty") or 0)

                    hrs_open = 0.0
                    if opened_ts:
                        try:
                            hrs_open = (now_utc.replace(tzinfo=None)
                                        - opened_ts.replace(tzinfo=None)).total_seconds() / 3600
                        except Exception:
                            pass

                    # جلب السعر الحالي
                    try:
                        price_now = await asyncio.get_event_loop().run_in_executor(
                            None, self.ex.live_price, sym
                        )
                    except Exception:
                        price_now = entry

                    pnl_pct = (price_now - entry) / entry * 100 if entry else 0
                    pnl_usd = (price_now - entry) * qty if entry and qty else 0
                    total_pnl += pnl_usd

                    # توصية بسيطة
                    if pnl_pct >= 8:
                        rec = "💰 TP قريب!"
                    elif pnl_pct >= 3:
                        rec = "✅ جيد"
                    elif pnl_pct >= -1:
                        rec = "⏳ راقب"
                    elif pnl_pct >= -3 and hrs_open > 4:
                        rec = "⚠️ ضعيف"
                    elif pnl_pct < -3:
                        rec = "🔴 قرب SL"
                    else:
                        rec = "🔄 انتظر"

                    pnl_sign = "+" if pnl_pct >= 0 else ""
                    base = sym.replace("/USDT", "")

                    # تنسيق السعر: أرقام صغيرة جداً تُعرض كاملة بدون scientific notation
                    def _fmt_price(p: float) -> str:
                        if p <= 0:
                            return "0"
                        if p < 0.0001:
                            return f"{p:.8f}"
                        elif p < 0.01:
                            return f"{p:.6f}"
                        elif p < 1:
                            return f"{p:.4f}"
                        elif p < 100:
                            return f"{p:.4f}"
                        else:
                            return f"{p:.2f}"

                    lines.append(
                        f"• <b>{base}</b> [{strat}]\n"
                        f"  ⏱{hrs_open:.1f}h | {pnl_sign}{pnl_pct:.1f}% (${pnl_usd:+.2f})\n"
                        f"  🛡 SL: <code>${_fmt_price(sl)}</code>\n"
                        f"  🎯 TP: <code>${_fmt_price(tp1)}</code>\n"
                        f"  {rec}"
                    )

                pnl_emoji = "✅" if total_pnl >= 0 else "❌"
                lines += [
                    "━━━━━━━━━━━━━━━━━━━━",
                    f"{pnl_emoji} P&L غير محقق: <code>${total_pnl:+.2f}</code>",
                ]

                await self._send(session, self.cfg.telegram_chat_id, "\n".join(lines))
                _log(f"[PosReview] ✅ تقرير أُرسل — {len(open_trades)} صفقة | P&L=${total_pnl:+.2f}")

            except asyncio.CancelledError:
                break
            except Exception as e:
                _log(f"[PosReview] ⚠️ {e}")

    async def watchlist_monitor(self, session: aiohttp.ClientSession):
        """فحص دوري لعملات قائمة المراقبة كل 15 دقيقة"""
        while self._running:
            await asyncio.sleep(900)  # 15 دقيقة
            try:
                self.db.watchlist_cleanup()
                items = self.db.watchlist_all()
                if not items:
                    continue
                for row in items:
                    sym = row["symbol"] if isinstance(row, dict) else row[0]
                    try:
                        await self._watchlist_check_symbol(session, sym)
                    except Exception as e:
                        _log(f"[Watchlist] ⚠️ {sym}: {e}")
            except Exception as e:
                _log(f"[Watchlist] ⚠️ monitor: {e}")

    async def _watchlist_check_symbol(self, session: aiohttp.ClientSession, symbol: str):
        """يفحص عملة في القائمة ويُرسل تنبيهاً إذا تحسنت الظروف"""
        self.db.watchlist_update_check(symbol)

        price    = self.ex.live_price(symbol)
        if price <= 0:
            return

        rsi_1h = self.ex.calc_rsi(symbol, "1h")
        rsi_15 = self.ex.calc_rsi(symbol, "15m")

        # حجم: آخر شمعة 1h مقابل متوسط 24 شمعة سابقة (نفس منطق /check)
        spike = 0.0
        try:
            df = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.fetch_ohlcv, symbol, "1h", 30)
            if df is not None and len(df) >= 10:
                v = df["volume"].astype(float)
                base = float(v.iloc[-25:-1].mean()) if len(v) >= 26 else float(v.iloc[:-1].mean())
                spike = float(v.iloc[-1]) / base if base > 0 else 0.0
        except Exception:
            return

        # Order Book
        ob_ratio = 1.0
        try:
            ob = self.ex.exchange.fetch_order_book(symbol, limit=20)
            bid_vol = sum(q for _, q in ob["bids"])
            ask_vol = sum(q for _, q in ob["asks"])
            ob_ratio = bid_vol / ask_vol if ask_vol > 0 else 1.0
        except Exception:
            pass

        # تقييم الظروف
        rsi_ok    = isinstance(rsi_1h, float) and 35 <= rsi_1h <= 65
        rsi15_ok  = isinstance(rsi_15, float) and rsi_15 < 70  # لم يتشبع قصير المدى
        vol_ok    = spike >= 1.5
        ob_ok     = ob_ratio >= 1.2

        score = sum([rsi_ok, rsi15_ok, vol_ok, ob_ok])

        _log(f"[Watchlist] {symbol} RSI1h={rsi_1h} RSI15m={rsi_15} spike×{spike:.1f} OB={ob_ratio:.2f} score={score}")

        _wl = getattr(self, "_wl_alert_ts", None)
        if _wl is None:
            _wl = self._wl_alert_ts = {}
        # الحجم شرط إلزامي + تبريد 3 ساعات لمنع التكرار
        if score >= 3 and vol_ok and time.time() - _wl.get(symbol, 0) > 3 * 3600:
            _wl[symbol] = time.time()
            # ✅ الظروف تحسنت — أرسل تنبيهاً
            rsi_1h_str = f"{rsi_1h:.1f}" if isinstance(rsi_1h, float) else "—"
            rsi_15_str = f"{rsi_15:.1f}" if isinstance(rsi_15, float) else "—"
            await self._send(session, self.cfg.telegram_chat_id,
                f"⚡ <b>تنبيه مراقبة — {symbol}</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                f"💰 السعر: <code>{price:.6g}</code>\n"
                f"📐 RSI 1h: <code>{rsi_1h_str}</code> | RSI 15m: <code>{rsi_15_str}</code>\n"
                f"🌊 Volume Spike: ×{spike:.1f}\n"
                f"📚 Order Book: {ob_ratio:.2f}\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                "✅ الظروف تحسنت — قد تكون فرصة دخول\n"
                f"استخدم /check {symbol.replace('/USDT','')} للفحص الكامل"
            )
            # لا تحذفها تلقائياً — قد ترتفع أكثر

    async def _cmd_status(self, session: aiohttp.ClientSession, chat_id: str, days: int = None):
        """يُرسل ملخص الوضع الحالي — اختياري: /status 7 لآخر 7 أيام"""
        try:
            balance  = self.ex.free_usdt()
            invested = sum(s.capital for s in self.slots.all())

            if days and days > 0:
                # ملخص آخر N يوم
                rows = self.db.execute(
                    """SELECT
                         COUNT(*) as total,
                         SUM(CASE WHEN net_pnl_usd > 0 THEN 1 ELSE 0 END) as wins,
                         COALESCE(SUM(net_pnl_usd), 0) as pnl
                       FROM trades
                       WHERE closed_at IS NOT NULL
                         AND opened_at >= NOW() - INTERVAL '%s days'""",
                    (days,), fetch=True
                )
                r = dict(rows[0]) if rows else {}
                total   = int(r.get("total") or 0)
                wins    = int(r.get("wins") or 0)
                pnl     = float(r.get("pnl") or 0)
                winrate = round(wins / total * 100, 1) if total else 0
                period_label = f"آخر {days} {'يوم' if days == 1 else 'أيام'}"

                # أفضل وأسوأ 3 صفقات في الفترة
                best = self.db.execute(
                    """SELECT symbol, net_pnl_usd, net_pnl_pct FROM trades
                       WHERE closed_at IS NOT NULL
                         AND opened_at >= NOW() - INTERVAL '%s days'
                       ORDER BY net_pnl_usd DESC LIMIT 3""",
                    (days,), fetch=True
                ) or []
                worst = self.db.execute(
                    """SELECT symbol, net_pnl_usd, net_pnl_pct FROM trades
                       WHERE closed_at IS NOT NULL
                         AND opened_at >= NOW() - INTERVAL '%s days'
                       ORDER BY net_pnl_usd ASC LIMIT 3""",
                    (days,), fetch=True
                ) or []

                lines = [
                    f"📊 <b>إحصاءات {period_label}</b>",
                    "━━━━━━━━━━━━━━━━━━━━",
                    f"💼 رصيد حر: <code>${balance:.2f}</code>",
                    f"📦 مستثمر: <code>${invested:.2f}</code>",
                    f"🔢 صفقات مفتوحة: <code>{self.slots.used}</code>",
                    "━━━━━━━━━━━━━━━━━━━━",
                    f"📅 الصفقات المغلقة: {total}",
                    f"💰 P&L: <code>${pnl:+.2f}</code>",
                    f"🎯 Win Rate: <code>{winrate}%</code>  ({wins}✅ / {total - wins}❌)",
                ]
                if best:
                    lines.append("━━━━━━━━━━━━━━━━━━━━")
                    lines.append("🏆 <b>أفضل صفقات:</b>")
                    for r in best:
                        r = dict(r)
                        sym = r.get("symbol","").replace("/USDT","")
                        lines.append(f"  🟢 {sym}: <code>${float(r.get('net_pnl_usd') or 0):+.2f}</code>  ({float(r.get('net_pnl_pct') or 0):+.1f}%)")
                if worst and float(dict(worst[0]).get("net_pnl_usd") or 0) < 0:
                    lines.append("━━━━━━━━━━━━━━━━━━━━")
                    lines.append("⚠️ <b>أسوأ صفقات:</b>")
                    for r in worst:
                        r = dict(r)
                        sym = r.get("symbol","").replace("/USDT","")
                        lines.append(f"  🔴 {sym}: <code>${float(r.get('net_pnl_usd') or 0):+.2f}</code>  ({float(r.get('net_pnl_pct') or 0):+.1f}%)")
            else:
                # الوضع الافتراضي: هذا الشهر
                monthly = self.db.get_monthly_summary()
                lines = [
                    "📊 <b>حالة البوت</b>",
                    "━━━━━━━━━━━━━━━━━━━━",
                    f"💼 رصيد حر: <code>${balance:.2f}</code>",
                    f"📦 مستثمر: <code>${invested:.2f}</code>",
                    f"🔢 صفقات مفتوحة: <code>{self.slots.used}</code>",
                    "━━━━━━━━━━━━━━━━━━━━",
                    f"📅 هذا الشهر: {monthly['total']} صفقة",
                    f"💰 P&L: <code>${monthly['pnl']:.2f}</code>",
                    f"🎯 Win Rate: <code>{monthly['winrate']}%</code>",
                    "━━━━━━━━━━━━━━━━━━━━",
                    "💡 <i>تلميح: /status 7 لآخر 7 أيام</i>",
                ]

            await self._send(session, chat_id, "\n".join(lines))
        except Exception as e:
            await self._send(session, chat_id, f"⚠️ {e}")

    async def _cmd_slots(self, session: aiohttp.ClientSession, chat_id: str):
        """تفاصيل الصفقات المفتوحة"""
        try:
            trades = self.slots.all()
            if not trades:
                await self._send(session, chat_id, "📭 لا توجد صفقات مفتوحة حالياً.")
                return
            lines = ["📋 <b>الصفقات المفتوحة:</b>", "━━━━━━━━━━━━━━━━━━━━"]
            for t in trades:
                price  = self.ex.live_price(t.symbol)
                pnl    = (price - t.entry_price) / t.entry_price * 100 if t.entry_price > 0 else 0
                emoji  = "🟢" if pnl > 0 else "🔴"
                lines.append(
                    f"{emoji} <b>{t.symbol}</b> [{t.strategy}]\n"
                    f"   دخول: {t.entry_price:.6g} | الآن: {price:.6g} | P&L: {pnl:+.1f}%\n"
                    f"   SL: {t.sl_price:.6g} | TP1: {t.tp1_price:.6g}"
                )
            await self._send(session, chat_id, "\n".join(lines))
        except Exception as e:
            await self._send(session, chat_id, f"⚠️ {e}")

    async def _cmd_close(self, session: aiohttp.ClientSession, chat_id: str, symbol: str):
        """إغلاق يدوي لصفقة مفتوحة"""
        try:
            # ابحث عن الصفقة في الـ slots
            state = None
            for s in self.slots.all():
                if s.symbol == symbol:
                    state = s
                    break

            if state is None:
                await self._send(session, chat_id,
                    f"❌ لا توجد صفقة مفتوحة لـ <b>{symbol.replace('/USDT','')}</b>\n"
                    f"استخدم /slots لرؤية الصفقات الحالية")
                return

            # جلب السعر الحالي
            price = self.ex.live_price(symbol)
            if not price or price <= 0:
                await self._send(session, chat_id,
                    f"⚠️ تعذّر جلب سعر <b>{symbol.replace('/USDT','')}</b> — حاول مرة أخرى")
                return

            pnl_pct = (price - state.entry_price) / state.entry_price * 100 if state.entry_price else 0
            hrs_open = (time.time() - state.opened_at) / 3600

            await self._send(session, chat_id,
                f"🔴 <b>إغلاق يدوي: {symbol.replace('/USDT','')}</b>\n"
                f"⏱ في الصفقة: {hrs_open:.1f} ساعة\n"
                f"💰 سعر الدخول: <code>{state.entry_price:.6g}</code>\n"
                f"📌 السعر الحالي: <code>{price:.6g}</code>\n"
                f"📊 P&L: <code>{pnl_pct:+.2f}%</code>\n"
                f"⏳ جاري تنفيذ البيع...")

            # تنفيذ الإغلاق عبر TradeMonitor
            if self.monitor is None:
                await self._send(session, chat_id, "❌ monitor غير متصل — أعد تشغيل البوت")
                return
            await self.monitor._close_position(state, price, "manual_close")

            await self._send(session, chat_id,
                f"✅ <b>تم إغلاق {symbol.replace('/USDT','')}</b>\n"
                f"📊 P&L النهائي: <code>{pnl_pct:+.2f}%</code>\n"
                f"💡 تم تحرير الـ slot للصفقات الجديدة")

        except Exception as e:
            _log(f"[TGCmd] /close error: {e}")
            await self._send(session, chat_id, f"❌ خطأ في الإغلاق: {e}")

    async def _send(self, session: aiohttp.ClientSession, chat_id: str, text: str):
        """يُرسل رداً مباشراً (بدون queue — استجابة فورية للأوامر)"""
        try:
            url = self.SEND_URL.format(token=self.cfg.telegram_token)
            await session.post(url,
                json={"chat_id": chat_id, "text": text[:4000], "parse_mode": "HTML"},
                timeout=aiohttp.ClientTimeout(total=15))
        except Exception as e:
            _log(f"[TGCmd] send error: {e}")


# ══════════════════════════════════════════════════════════════
# ORCHESTRATOR
# ══════════════════════════════════════════════════════════════
class Orchestrator:
    def __init__(self, cfg: Config):
        self.cfg       = cfg
        self.db        = TradeDB(cfg.database_url, cfg.fallback_db_url)
        self.ex        = Executor(cfg)
        self.slots     = SlotManager(cfg.max_slots, cfg.capital_per_trade)
        self.slots._free_usdt_fn = self.ex.free_usdt  # ربط الرصيد الحر الديناميكي
        self.strategy  = StrategyEngine(cfg, self.ex)
        self.ai        = AIAdvisor(cfg)
        self.binance   = BinanceListingMonitor(cfg, self.ex)
        self.funding   = FundingRateDetector(cfg)
        self.events    = EventFilter()
        self.deriv     = DerivativesData()
        self.dex       = DexScreenerTrending()
        self.stable    = StablecoinFlow()
        self._daily_cache = (0.0, 0.0)
        self.news      = CryptoPanicFilter(cfg)
        self.lunar     = LunarCrushSignal(cfg)
        # SignalAggregator يحصل على مراجع CryptoPanic لدمج إشاراتها
        self.signals   = SignalAggregator(cfg, self.ex, self.db,
                                          news=self.news)
        self.signals.dex = self.dex
        self.fear_greed = FearGreedIndex()
        self.btc_filter = BTCTrendFilter(self.ex)
        self.oi_monitor = OpenInterestMonitor()
        self._processing: set = set()
        self._processing_lock = threading.Lock()
        self._report_tick = 0
        # cooldown مشترك: نفس القاموس بالمرجع بين Orchestrator و TradeMonitor
        # TradeMonitor يُسجّل فيه، SafeScan يقرأ منه — لا إعادة شراء الغبار
        self._closed_cooldown: dict[str, float] = {}
        # عملات تم شراؤها في هذه الجلسة (لمنع التكرار حتى لو فشل DB)
        self._session_bought: dict[str, float] = {}  # symbol -> timestamp آخر شراء
        self.monitor   = TradeMonitor(cfg, self.ex, self.slots, self.db,
                                      closed_cooldown=self._closed_cooldown)
        # /check و /status و /slots و /close عبر Telegram
        self.tg_cmd    = TelegramCommandHandler(
            cfg, self.ex, self.slots, self.db, self.strategy
        )
        self.tg_cmd.monitor = self.monitor  # ربط TradeMonitor للأوامر اليدوية

    def _calc_capital(self) -> float:
        if self.cfg.capital > 0:
            return self.cfg.capital
        # حجم الصفقة = CAPITAL_PER_TRADE ثابت (40 USDT افتراضياً)
        # البوت يفتح صفقات طالما الرصيد الحر >= capital_per_trade
        free = self.ex.free_usdt()
        invested = sum(s.capital for s in self.slots.all())
        total = free + invested
        cap = self.cfg.capital_per_trade
        _log(f"[Capital] free=${free:.2f} invested=${invested:.2f} total=${total:.2f} per_slot=${cap:.2f}")
        return cap

    async def _send_tg(self, text: str, msg_type: str = "misc"):
        await tg_send(self.cfg.telegram_token, self.cfg.telegram_chat_id, text, msg_type)

    async def _startup_notify(self):
        balance = self.ex.free_usdt()
        cap     = self._calc_capital()
        monthly = self.db.get_monthly_summary()
        sources = []
        if self.cfg.top_gainers_enabled:
            sources.append("🏆 Top Gainers")
        if self.cfg.coingecko_enabled:
            sources.append("🌐 CoinGecko")
        if self.cfg.new_listings_enabled:
            sources.append("🆕 New Listings")
        if self.cfg.vol_anomaly_enabled:
            sources.append("🌊 Volume Anomaly")
        if self.cfg.orderbook_enabled:
            sources.append("📚 Order Book")
        if self.cfg.binance_listing_enabled:
            sources.append("📢 Binance Listing")
        if self.cfg.funding_rate_enabled:
            sources.append("📉 Funding Rate")
        if self.cfg.cryptopanic_enabled:
            sources.append("🔴🟢 News Signals")
        if self.cfg.lunarcrush_enabled:
            sources.append("🌙 LunarCrush")
        if self.cfg.coingecko_gainers_enabled:
            sources.append("📈 CoinGecko Gainers")
        if self.cfg.small_cap_enabled:
            sources.append("🔭 Small Cap Spikes")

        text = (
            "🚀 <b>MEXC Scalping Bot v5 — Ultra Rocket Edition</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"💼 رصيد: <code>${balance:.2f}</code> | "
            f"حصة/صفقة: <code>${cap:.2f}</code>\n"
            f"📊 Slots: <code>{self.slots.used}/{self.cfg.max_slots}</code>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "📡 <b>مصادر الإشارات:</b>\n"
            f"{'  '.join(sources)}\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "⚡ الاستراتيجيات: S4 Accumulation 🔮 | S1 RSI | S2 Momentum | S3 Rocket 🚀 | New Listing 🆕\n"
            f"🔍 TradeMonitor: كل {self.cfg.monitor_interval}ث (لحظي)\n"
            f"📈 الشهر: {monthly['total']} صفقة | "
            f"P&L: <code>${monthly['pnl']:.2f}</code> | "
            f"Win: <code>{monthly['winrate']}%</code>"
        )
        await self._send_tg(text)

    def _shadow(self, symbol: str, signal: dict, reason: str):
        """يسجّل إشارة رُفضت لنقيس لاحقاً هل كان الرفض صحيحاً"""
        try:
            price = float(signal.get("price") or 0) or float(self.ex.live_price(symbol))
            if price <= 0:
                return
            dup = self.db.execute(
                "SELECT 1 FROM shadow_signals WHERE symbol=%s AND reason=%s "
                "AND created_at > NOW() - INTERVAL '1 hour' LIMIT 1", (symbol, reason), fetch=True)
            if dup:
                return
            self.db.execute(
                "INSERT INTO shadow_signals (symbol,strategy,reason,price0) VALUES (%s,%s,%s,%s)",
                (symbol, str(signal.get("strategy", "")), reason[:60], price))
        except Exception:
            pass

    async def _shadow_update(self):
        loop = asyncio.get_event_loop()
        def work():
            rows = self.db.execute(
                "SELECT id, symbol, price0, created_at < NOW() - INTERVAL '4 hours' AS is4, p1h "
                "FROM shadow_signals WHERE created_at > NOW() - INTERVAL '12 hours' AND "
                "((p1h IS NULL AND created_at < NOW() - INTERVAL '1 hour') OR "
                " (p4h IS NULL AND created_at < NOW() - INTERVAL '4 hours')) LIMIT 25", fetch=True) or []
            for r in rows:
                try:
                    p = float(self.ex.live_price(r["symbol"]))
                    if p <= 0:
                        continue
                    if r["is4"]:
                        self.db.execute("UPDATE shadow_signals SET p4h=%s, p1h=COALESCE(p1h,%s) WHERE id=%s", (p, p, r["id"]))
                    else:
                        self.db.execute("UPDATE shadow_signals SET p1h=%s WHERE id=%s", (p, r["id"]))
                except Exception:
                    pass
        await loop.run_in_executor(None, work)

    def _daily_realized(self) -> float:
        """صافي الصفقات المغلقة اليوم (يوم مسقط UTC+4)، يُخزَّن دقيقة"""
        t, v = self._daily_cache
        if time.time() - t < 60:
            return v
        rows = self.db.execute(
            "SELECT COALESCE(SUM(net_pnl_usd),0) AS p FROM trades WHERE "
            "closed_at >= date_trunc('day', NOW() AT TIME ZONE 'Asia/Muscat') AT TIME ZONE 'Asia/Muscat' "
            "AND net_pnl_usd IS NOT NULL AND strategy<>'DUST' "
            "AND COALESCE(exit_type,'') NOT LIKE 'dust%%' AND COALESCE(exit_type,'') NOT IN ('heal_dust','dead_coin_autoheal')",
            fetch=True)
        v = float(rows[0]["p"]) if rows else 0.0
        self._daily_cache = (time.time(), v)
        return v

    async def _process_symbol(self, session: aiohttp.ClientSession,
                               symbol: str, capital: float,
                               signal_source: str = "scan",
                               force_new_listing: bool = False,
                               free_usdt: float = 0.0):
        with self._processing_lock:
            if symbol in self._processing:
                return
            # فحص بسيط أولاً (بدون API)
            if not self.slots.is_vacant(symbol):
                return
            self._processing.add(symbol)

        try:
            base = symbol.replace("/USDT", "")
            if self.cfg.shariah_filter and base in self.cfg.blacklisted_assets:
                return
            if base in self.ex._geo_blocked:
                return  # محجوبة جغرافياً (11444)

            # ── فلتر التكرار: لا تفتح نفس العملة أكثر من مرة واحدة في 24 ساعة ──
            MAX_TRADES_PER_SYMBOL_24H = 1
            try:
                recent_count = self.db.execute(
                    """SELECT COUNT(*) as cnt FROM trades
                       WHERE symbol = %s
                         AND opened_at >= NOW() - INTERVAL '24 hours'
                         AND strategy NOT IN ('DUST','RESTORED')
                         AND COALESCE(exit_type,'') NOT LIKE 'dust%%'
                         AND COALESCE(exit_type,'') NOT IN ('heal_dust','dead_coin_autoheal','reconcile_ghost')""",
                    (symbol,), fetch=True
                )
                cnt_24h = int((recent_count[0]["cnt"] if recent_count else 0))
                if cnt_24h >= MAX_TRADES_PER_SYMBOL_24H:
                    _log(f"[RepeatFilter] 🚫 {symbol} فُتحت {cnt_24h}× في 24h — تخطي")
                    return
            except Exception:
                pass  # إذا فشل الاستعلام → نكمل بدون حجب

            # ── فلتر السعر الأدنى: نرفض العملات الشبه-ميتة (أقل من 1e-9 دولار) ──
            # AIDOGE بسعر 4e-12 مثال — مستحيل تداولها بشكل سليم
            MIN_PRICE = 1e-9
            try:
                _quick_price = self.ex.live_price(symbol)
                if _quick_price > 0 and _quick_price < MIN_PRICE:
                    _log(f"[PriceFilter] 🚫 {symbol} سعر={_quick_price:.3e} < {MIN_PRICE:.0e} — تخطي")
                    return
            except Exception:
                pass

            # اختر الاستراتيجية بناءً على المصدر
            signal = None

            if force_new_listing:
                # عملة جديدة — استراتيجية خاصة
                signal = self.strategy.check_new_listing(symbol, self.cfg)
            else:
                # S5 أولاً إذا جاء من Top Gainers (momentum قوي من Binance)
                is_s5 = signal_source.startswith("s5_top_gainer")
                is_s6 = signal_source.startswith("s6_early_mover")
                is_s7 = signal_source.startswith("s7_snapshot")
                if is_s5 or is_s6 or is_s7:
                    try:
                        chg_pct = float(signal_source.split("_")[-2].replace("pct", "")) if "pct" in signal_source else 0.0
                    except Exception:
                        chg_pct = 0.0
                    try:
                        if is_s7:
                            _p = signal_source.split("_")
                            _c15, _rt = float(_p[2]), float(_p[3])
                            signal = await asyncio.get_event_loop().run_in_executor(
                                None, self.strategy.check_s7, symbol, _c15, _rt
                            )
                        elif is_s6:
                            # S6 يستخدم check_s6_early (شموع 5m، RSI أكثر مرونة)
                            signal = await asyncio.get_event_loop().run_in_executor(
                                None, self.strategy.check_s6_early, symbol, chg_pct
                            )
                        else:
                            signal = await asyncio.get_event_loop().run_in_executor(
                                None, self.strategy.check_s5, symbol, chg_pct
                            )
                    except Exception:
                        signal = None
                    # إذا رفض → لا نجرب الاستراتيجيات الأخرى
                    if not signal:
                        return
                else:
                    # S4 أولاً (تنبؤي 🔮 — قبل الحركة)، S1 ثانياً (ارتداد)،
                    # S2 ثالثاً (momentum مبكر)، S3 أخيراً (رجعي — بعد الحركة)
                    for checker in [self.strategy.check_s4,
                                     self.strategy.check_s1,
                                     self.strategy.check_s2,
                                     self.strategy.check_s3]:
                        try:
                            signal = await asyncio.get_event_loop().run_in_executor(
                                None, checker, symbol
                            )
                            if signal:
                                break
                        except Exception:
                            continue

            if not signal:
                return

            signal["signal_source"] = signal_source

            # ── تسجيل الفرصة في DB (لتقرير المقارنة اليومي) ──
            try:
                self.db.save_opportunity(
                    symbol=symbol,
                    strategy=signal.get("strategy", "unknown"),
                    signal_source=signal_source,
                    score=int(signal.get("score", 0)),
                    rsi_15m=float(signal.get("rsi_15m") or 0),
                    rsi_1h=float(signal.get("rsi_1h") or 0),
                    vol_ratio=float(signal.get("vol_ratio") or 0),
                    price=float(signal.get("price") or 0),
                    was_traded=False,  # يُحدَّث عند الدخول الفعلي
                    skip_reason=""     # يُحدَّث إذا رُفضت
                )
            except Exception:
                pass  # لا نوقف التداول بسبب DB logging

            # فلتر الحجم — SAFE_COINS تتجاوز هذا الفلتر (حجمها دائماً كافٍ)
            _SAFE_SET2 = {s.replace("/USDT","") for s in self.ex.SAFE_COINS}
            _skip_vol_check = symbol.replace("/USDT","") in _SAFE_SET2
            if not _skip_vol_check:
                try:
                    ticker  = self.ex.exchange.fetch_ticker(symbol)
                    vol_usd = float(ticker.get("quoteVolume") or
                                    ticker.get("baseVolume", 0) * signal["price"])
                    min_vol = 10000 if force_new_listing else self.cfg.min_volume_usd
                    if vol_usd < min_vol:
                        _log(f"[Vol] ⬇️ {symbol} حجم ${vol_usd:.0f} < ${min_vol:.0f} — تخطي")
                        return
                except Exception:
                    return

            # فلتر الأخبار السلبية (CryptoPanic)
            if self.news.is_blocked(symbol):
                _log(f"[News🔴] ⚠️ {symbol} عليها أخبار سلبية — تخطي")
                return

            # ── بوابة جودة S3: لا نشتري الارتفاعات الضعيفة الحجم ولا المتشبعة ──
            # (تحليل 16 صفقة: كل الخاسرة الكبيرة دخلت بـ Vol×<0.8، وكل الرابحة بـ ≥1.0)
            if signal.get("strategy") in ("S2", "S4") and not force_new_listing:
                _vr24 = float(signal.get("vol_ratio") or 0)
                _min24 = float(os.environ.get("S24_MIN_VOL_RATIO", "1.0"))
                if 0 < _vr24 < _min24:
                    _log(f"[QualityGate] 🚫 {symbol} {signal.get('strategy')} حجم ضعيف vol×{_vr24:.1f} < {_min24:.1f} — تخطي")
                    self._shadow(symbol, signal, "vol_s24")
                    return
            if signal.get("strategy") == "S1" and not force_new_listing:
                _vr1 = float(signal.get("vol_ratio") or 0)
                _min1 = float(os.environ.get("S1_MIN_VOL_RATIO", "1.2"))
                if 0 < _vr1 < _min1:
                    _log(f"[QualityGate] 🚫 {symbol} S1 حجم ضعيف vol×{_vr1:.1f} < {_min1:.1f} — تخطي")
                    self._shadow(symbol, signal, "vol_s1")
                    return
            if signal.get("strategy") == "S2" and not force_new_listing:
                # إيقاف S2 (زخم) أثناء الخوف الشديد — 0 = تعطيل الإيقاف
                try:
                    _fg2 = int(self.fear_greed.value)
                    _s2p = int(os.environ.get("S2_FEAR_PAUSE_MAX", "10"))
                    if self.cfg.fear_greed_enabled and _s2p > 0 and 0 <= _fg2 <= _s2p:
                        _log(f"[QualityGate] 😱 {symbol} S2 موقوف — الخوف الشديد {_fg2}/100 ≤ {_s2p}")
                        self._shadow(symbol, signal, "fear_s2")
                        return
                except Exception:
                    pass
            if signal.get("strategy") == "S3" and not force_new_listing:
                # إيقاف مؤقت لصفقات S3 الجديدة عند الخوف الشديد (الصفقات المفتوحة لا تتأثر)
                try:
                    _fg = int(self.fear_greed.value)
                    if (self.cfg.fear_greed_enabled and self.cfg.s3_fear_pause_max > 0
                            and 0 <= _fg <= self.cfg.s3_fear_pause_max):
                        _log(f"[QualityGate] 😱 {symbol} S3 موقوف — الخوف الشديد {_fg}/100 ≤ {self.cfg.s3_fear_pause_max}")
                        self._shadow(symbol, signal, "fear_s3")
                        return
                except Exception:
                    pass
                _vr  = float(signal.get("vol_ratio") or 0)
                _rsi = float(signal.get("rsi") or 0)
                if _vr < self.cfg.s3_min_vol_ratio:
                    _log(f"[QualityGate] 🚫 {symbol} S3 حجم ضعيف vol×{_vr:.1f} < {self.cfg.s3_min_vol_ratio:.1f} — تخطي")
                    self._shadow(symbol, signal, "vol_s3")
                    return
                if _rsi > self.cfg.s3_rsi_cap:
                    _log(f"[QualityGate] 🚫 {symbol} S3 متشبع RSI={_rsi:.0f} > {self.cfg.s3_rsi_cap:.0f} — تخطي")
                    self._shadow(symbol, signal, "rsi_s3")
                    return

            # ── فلتر الوقت (Time-Based Quality Filter) ──
            # الأوقات الذهبية بتوقيت مسقط (UTC+4):
            #   08:00-12:00 (أوروبا تفتح)
            #   14:00-18:00 (أمريكا تفتح)
            #   20:00-00:00 (ذروة التداول العالمي)
            # الأوقات الهادئة (02:00-06:00): نرفع عتبات القبول بـ 50%
            _muscat_hour = (datetime.datetime.utcnow().hour + 4) % 24
            _dead_hours  = 2 <= _muscat_hour <= 6   # السوق شبه ميت
            if _dead_hours and not force_new_listing:
                strat = signal.get("strategy", "")
                vol_r = signal.get("vol_ratio", 1.0)
                gain  = signal.get("gain_pct", 0.0)
                # في الساعات الميتة نطلب زخماً أعلى بـ 50%
                if strat in ("S3", "S5", "S6") and (vol_r < 2.0 or gain < 3.0):
                    _log(f"[TimeFilter] 🌙 {symbol} ساعات هادئة ({_muscat_hour}:00 مسقط) — vol×{vol_r:.1f} gain={gain:.1f}% غير كافٍ")
                    return
                _log(f"[TimeFilter] 🌙 {symbol} ساعات هادئة لكن الإشارة قوية ({strat} vol×{vol_r:.1f}) — نقبل")

            # ── فلتر BTC Trend ──
            if self.cfg.btc_filter_enabled and not force_new_listing:
                if self.btc_filter.is_market_crashed():
                    _log(f"[BTCFilter] 🔴 BTC انهار {self.btc_filter.change_1h:+.2f}% — تجميد الصفقات الجديدة")
                    return
                if self.btc_filter.is_market_weak():
                    _log(f"[BTCFilter] 🟠 BTC ضعيف {self.btc_filter.change_1h:+.2f}% — تقليل الحجم")
                    signal["btc_weak"] = True  # يُستخدم لاحقاً لتقليل الحجم

            # ── فلتر Fear & Greed (Extreme Greed تحذير فقط، لا تجميد) ──
            if self.cfg.fear_greed_enabled:
                fg = self.fear_greed.value
                if fg >= self.cfg.fear_greed_freeze:
                    _log(f"[FearGreed] 🤑 {fg}/100 Extreme Greed — تقليل حجم")
                    signal["fg_extreme_greed"] = True
                elif fg <= 20:
                    _log(f"[FearGreed] 😱 {fg}/100 Extreme Fear — فرصة ذهبية!")
                    signal["fg_extreme_fear"] = True

            # ── EMA Cross — فلتر اتجاه (يُطبَّق على S1-S6، SAFE_COINS معفاة) ──
            _SAFE_SET_EMA = {s.replace("/USDT","") for s in self.ex.SAFE_COINS}
            _is_safe_ema  = symbol.replace("/USDT","") in _SAFE_SET_EMA
            if self.cfg.ema_cross_enabled and not _is_safe_ema and signal.get("strategy") in ("S1", "S2", "S3", "S4", "S5", "S6"):
                try:
                    df1h = await asyncio.get_event_loop().run_in_executor(
                        None, self.ex.fetch_ohlcv, symbol, "1h", 50
                    )
                    ema_trend = check_ema_cross(df1h, self.cfg.ema_fast, self.cfg.ema_slow)
                    if ema_trend == "bearish":
                        _log(f"[EMA🔀] ⬇️ {symbol} EMA{self.cfg.ema_fast}<EMA{self.cfg.ema_slow} — ترند هابط، تخطي {signal['strategy']}")
                        return
                    elif ema_trend == "bullish":
                        _log(f"[EMA🔀] ✅ {symbol} EMA تقاطع صاعد")
                        signal["ema_boost"] = True
                except Exception:
                    pass  # إذا فشل الفحص → لا نوقف الصفقة

            # Funding Rate — إضافة نقاط إذا كان squeeze candidate
            if self.funding.is_squeeze_candidate(symbol):
                rate = self.funding.get_rate(symbol)
                _log(f"[Funding📉] 🎯 {symbol} Funding={rate:.4f} — Squeeze قادم! نقاط إضافية")
                signal["funding_boost"] = True

            # LunarCrush — إشارة اجتماعية
            if self.cfg.lunarcrush_enabled and self.lunar.is_hot(symbol):
                score = self.lunar.get_score(symbol)
                _log(f"[LunarCrush🌙] 🔥 {symbol} Galaxy Score={score:.0f} — ضجة اجتماعية!")
                signal["lunar_boost"] = True

            # CryptoPanic Bullish — خبر إيجابي = boost
            if self.news.is_bullish(symbol):
                _log(f"[News🟢] 🔥 {symbol} خبر إيجابي — نقاط إضافية!")
                signal["news_bullish"] = True

            # Order Book Pressure — فلتر إضافي (يُتجاوز لـ SAFE_COINS)
            _SAFE_SET = {s.replace("/USDT","") for s in self.ex.SAFE_COINS}
            _is_safe_coin = symbol.replace("/USDT","") in _SAFE_SET
            if self.cfg.orderbook_enabled and not force_new_listing and not _is_safe_coin:
                ob_ratio = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.get_orderbook_pressure, symbol
                )
                if ob_ratio < 0.6:  # ضغط بيع واضح — تجنب (رُفع من 0.3 إلى 0.6 لفلترة أقوى)
                    _log(f"[OrderBook] ⚠️ {symbol} ضغط بيع ({ob_ratio:.2f}) — تخطي")
                    return
                # أضف نقاط إضافية إذا كان ضغط شراء قوي
                if ob_ratio >= self.cfg.orderbook_ratio_min:
                    signal["ob_boost"] = True

            ai_vote = "approve"  # يُحسم لاحقاً بعد اجتياز كل البوابات (توفير رصيد AI)

            # فحص ثانٍ مع الرصيد الحر (بعد AI approval)
            check_bal = free_usdt if free_usdt > 0 else self.ex.free_usdt()
            if not self.slots.can_open(symbol, check_bal):
                return

            # ── تعديل حجم الصفقة بناءً على Fear & Greed + BTC Trend ──
            capital_multiplier = 1.0
            if self.cfg.fear_greed_enabled:
                capital_multiplier *= self.fear_greed.position_size_multiplier()
            if self.cfg.btc_filter_enabled:
                capital_multiplier *= self.btc_filter.position_size_multiplier()
            capital_multiplier *= self.stable.size_multiplier()
            # حد أدنى 0.5× وأقصى 1.3×
            capital_multiplier = max(0.5, min(1.3, capital_multiplier))
            if abs(capital_multiplier - 1.0) > 0.05:
                adj_capital = round(capital * capital_multiplier, 2)
                _log(f"[CapAdj] 💰 {symbol} رأس مال: ${capital:.2f} × {capital_multiplier:.2f} = ${adj_capital:.2f}")
                capital = adj_capital

            # ── Open Interest — تحقق وسجّل + block عند خطر liquidation ──
            if self.cfg.oi_enabled:
                try:
                    oi_chg = await self.oi_monitor.refresh_symbol(session, symbol)
                    if oi_chg is not None:
                        price_chg = signal.get("gain_pct", 0.0)
                        oi_sig = self.oi_monitor.get_signal(symbol, price_chg)
                        if oi_sig == "boost":
                            _log(f"[OI📊] ✅ {symbol} OI↑{oi_chg:+.1f}% + Price↑ — زخم حقيقي!")
                            signal["oi_boost"] = True
                        elif oi_sig == "warning":
                            # OI ترتفع + سعر ينخفض = ضغط تصفية وشيك → تجنب الدخول
                            _log(f"[OI📊] 🚫 {symbol} OI↑{oi_chg:+.1f}% + Price↓ — خطر liquidation، تخطي")
                            return
                except Exception:
                    pass

            # ── قاطع الخسارة اليومي ──
            if not force_new_listing:
                _dl = float(os.environ.get("DAILY_LOSS_LIMIT_USD", "4.0"))
                if _dl > 0:
                    _dp = await asyncio.get_event_loop().run_in_executor(None, self._daily_realized)
                    if _dp <= -_dl:
                        _log(f"[CircuitBreaker] ⛔ {symbol} خسارة اليوم ${_dp:.2f} ≤ -${_dl:.1f} — لا دخول جديد اليوم")
                        return

            # ── حدث سلبي قريب (فك قفل/إلغاء إدراج) ──
            _ev = self.events.reason(symbol)
            if _ev and not force_new_listing:
                _log(f"[QualityGate] 🗓 {symbol} حدث سلبي قريب: {_ev} — تخطي")
                self._shadow(symbol, signal, "event")
                return

            # ── زخم متزاحم (Funding مرتفع) + اتجاه BTC الهابط ──
            if signal.get("strategy") in ("S3", "S5", "S6", "S7") and not force_new_listing:
                _fr = max(self.funding.get_rate(symbol), self.deriv.funding(symbol))
                if _fr >= float(os.environ.get("FUNDING_CROWDED", "0.0008")):
                    _log(f"[QualityGate] 👥 {symbol} Funding={_fr:.4f} ({self.deriv.source}) — شراء متزاحم — تخطي")
                    self._shadow(symbol, signal, "funding_crowded")
                    return
                _oic = self.deriv.oi_change_1h(symbol)
                if _oic <= -float(os.environ.get("OI_DROP_MAX_PCT", "6")):
                    _log(f"[QualityGate] 📉 {symbol} الفائدة المفتوحة هبطت {_oic:.1f}% في ساعة — صعود ضعيف (تغطية مراكز) — تخطي")
                    self._shadow(symbol, signal, "oi_drop")
                    return
                if self.btc_filter.regime_down and self.btc_filter.change_4h < -2.5:
                    _log(f"[QualityGate] 🐻 {symbol} BTC تحت EMA 4H/1D وهابط 4H={self.btc_filter.change_4h:+.1f}% — تخطي")
                    self._shadow(symbol, signal, "btc_regime")
                    return

            # ── هبوط BTC السريع: لا ارتداد/شراء أثناء الانهيار (S1/S2/S4) ──
            if signal.get("strategy") in ("S1", "S2", "S4") and not force_new_listing:
                _b1 = float(self.btc_filter.change_1h)
                if _b1 <= -float(os.environ.get("BTC_1H_DUMP_MAX", "1.5")):
                    _log(f"[QualityGate] 🩸 {symbol} BTC 1H={_b1:+.1f}% — هبوط سريع، لا شراء ارتداد — تخطي")
                    self._shadow(symbol, signal, "btc_dump")
                    return

            # ── فحص السيولة (الفارق + عمق الدفتر) ──
            if not force_new_listing:
                _liq_ok, _liq_why, _sp = await asyncio.get_event_loop().run_in_executor(
                    None, self.ex.check_liquidity, symbol, capital)
                if not _liq_ok:
                    _log(f"[QualityGate] 💧 {symbol} سيولة ضعيفة: {_liq_why} — تخطي")
                    self._shadow(symbol, signal, "liquidity")
                    return

            # ── بوابة المحترف: لا نشتري عملة في اتجاه هابط أو أضعف من البيتكوين ──
            if not force_new_listing and os.environ.get("PRO_GATE", "1") == "1":
                try:
                    def _pro_check():
                        d1 = self.ex.fetch_ohlcv(symbol, "1h", limit=60)
                        if d1 is None or len(d1) < 55:
                            return True, "no_data", {}
                        c = d1["close"]
                        ema20 = c.ewm(span=20, adjust=False).mean().iloc[-1]
                        ema50 = c.ewm(span=50, adjust=False).mean().iloc[-1]
                        px = float(c.iloc[-1])
                        ch4 = (px / float(c.iloc[-5]) - 1) * 100   # تغيّر 4 ساعات
                        info = {"ema20": ema20, "ema50": ema50, "ch4": ch4}
                        if signal.get("strategy") in ("S5", "S6", "S7"):
                            # زخم/انفجار مبكر: السعر يكون تحت EMA50 في بدايته → لا نشترط الاتجاه
                            return True, "momentum_exempt", info
                        if px < ema50:
                            return False, f"السعر تحت EMA50 على 1H (اتجاه هابط)", info
                        if ema20 < ema50:
                            return False, "EMA20 تحت EMA50 على 1H", info
                        return True, "ok", info
                    _ok, _why, _inf = await asyncio.get_event_loop().run_in_executor(None, _pro_check)
                    if not _ok:
                        _log(f"[ProGate] 🚫 {symbol} {signal.get('strategy')} — {_why}")
                        self._shadow(symbol, signal, "pro_trend")
                        return
                    # قوة نسبية: يجب ألا تكون العملة أضعف من البيتكوين خلال 4 ساعات
                    _btc4 = float(self.btc_filter.change_4h)
                    if _inf and _inf.get("ch4", 0) < _btc4 - 0.3:
                        _log(f"[ProGate] 🚫 {symbol} أضعف من BTC (4h {_inf['ch4']:+.1f}% < {_btc4:+.1f}%)")
                        self._shadow(symbol, signal, "pro_rs")
                        return
                    # لا مطاردة: RSI مرتفع بعد تقاطع (S2) أو أي استراتيجية غير الزخم
                    _rsi_in = float(signal.get("rsi") or 0)
                    if signal.get("strategy") in ("S1", "S2", "S4") and _rsi_in > float(os.environ.get("PRO_MAX_RSI", "62")):
                        _log(f"[ProGate] 🚫 {symbol} RSI={_rsi_in:.0f} مطاردة — تخطي")
                        self._shadow(symbol, signal, "pro_chase")
                        return
                except Exception as _pe:
                    _log(f"[ProGate] {symbol}: {_pe}")

            # ── بوابة التذبذب: وقف الخسارة محدود بـ 6%، فلا ندخل عملة تذبذبها (ATR) أكبر منه بكثير ──
            # (XEF: ATR=10.3% وSL=6% → خسرت -10.4% بقفزة تحت الوقف)
            if not force_new_listing:
                try:
                    _atr_gate = await asyncio.get_event_loop().run_in_executor(
                        None, self.strategy._calc_atr, symbol, "1h", 14
                    )
                    _atr_max = float(os.environ.get("ENTRY_MAX_ATR_PCT", "8.0"))
                    if _atr_gate > _atr_max:
                        _log(f"[QualityGate] 🌪 {symbol} ATR={_atr_gate:.1f}% > {_atr_max:.0f}% — "
                             f"الوقف لا يحمي من هذا التذبذب — تخطي")
                        self._shadow(symbol, signal, "atr")
                        return
                except Exception as _ae:
                    _log(f"[QualityGate] ATR {symbol}: {_ae}")

            # AI موافقة (آخر خطوة قبل الشراء) — SAFE_COINS تُوافق تلقائياً لتجنب التأخير
            _SAFE_SET3 = {s.replace("/USDT","") for s in self.ex.SAFE_COINS}
            if symbol.replace("/USDT","") in _SAFE_SET3:
                ai_vote = "approve"
                _log(f"[AI] 🛡️ {symbol} SAFE_COIN — موافقة تلقائية")
            else:
                _ck = (symbol, signal["strategy"])
                _cache = getattr(self, "_ai_cache", None)
                if _cache is None:
                    _cache = self._ai_cache = {}
                _hit = _cache.get(_ck)
                if _hit and time.time() - _hit[0] < 1800:
                    ai_vote = _hit[1]
                else:
                    ai_vote = await self.ai.approve(
                        session, symbol, signal["strategy"],
                        signal["rsi"], signal["gain_pct"], signal["vol_ratio"],
                        signal_source
                    )
                    _cache[_ck] = (time.time(), ai_vote)
                if ai_vote == "reject":
                    _log(f"[AI] ❌ {symbol} رُفض")
                    return

            # تنفيذ الشراء
            result = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.market_buy, symbol, capital
            )
            if not result:
                return

            price   = result["price"]
            qty     = result["qty"]
            targets = self.strategy.calc_targets({**signal, "price": price, "symbol": symbol})

            # وضع TP1 Limit Order
            tp1_oid = await asyncio.get_event_loop().run_in_executor(
                None, self.ex.place_limit_sell, symbol, qty, targets["tp1"]
            )

            atr_now = self.strategy._calc_atr(symbol, "1h", 14)
            state = SlotState(
                symbol=symbol, strategy=signal["strategy"],
                signal_source=signal_source,
                entry_price=price, filled_qty=qty, remaining_qty=qty,
                capital=capital, sl_price=targets["sl"],
                tp1_price=targets["tp1"], tp2_price=targets["tp2"], tp3_price=targets["tp3"],
                tp1_order_id=tp1_oid or "", db_trade_id=None, highest_price=price,
                atr_pct=atr_now,
            )

            trade_id = self.db.upsert_trade(
                symbol, signal["strategy"], price, qty, capital,
                targets["sl"], targets["tp1"], targets["tp2"], targets["tp3"],
                ai_verdict=ai_vote, tp1_order_id=tp1_oid or "",
                signal_source=signal_source
            )
            if trade_id:
                state.db_trade_id = trade_id
                try:
                    import json as _json
                    _snap = {
                        "rsi": round(float(signal.get("rsi") or 0), 1),
                        "vol": round(float(signal.get("vol_ratio") or 0), 2),
                        "gain": round(float(signal.get("gain_pct") or 0), 2),
                        "fg": int(self.fear_greed.value) if self.fear_greed.value is not None else None,
                        "btc1h": round(float(self.btc_filter.change_1h), 2),
                        "btc4h": round(float(self.btc_filter.change_4h), 2),
                        "atr": round(float(atr_now or 0), 2),
                        "sl": round((price - float(targets["sl"])) / price * 100, 2),
                        "tp1": round((float(targets["tp1"]) - price) / price * 100, 2),
                        "hr": int(time.time() // 3600 % 24),
                        "score": signal.get("score"),
                    }
                    self.db.execute("UPDATE trades SET notes=%s WHERE id=%s",
                                    (_json.dumps(_snap), trade_id))
                except Exception as _ne:
                    _log(f"[DB] snapshot {symbol}: {_ne}")

            self.slots.occupy(state)

            # إعادة محاولة TP1 إذا فشل وضعه
            if not tp1_oid:
                _log(f"[Bot] ⚠️ TP1 order فشل — ستُعاد المحاولة عبر Monitor")
                self.monitor.add_pending({
                    "action": "place_tp",
                    "symbol": symbol,
                })

            # إشعار Telegram
            emoji   = {"S4": "🔮", "S3": "🚀", "NEW_LISTING": "🆕", "S1": "📉", "S2": "📈", "S7": "⚡"}.get(signal["strategy"], "📊")
            boosts = []
            if signal.get("ob_boost"):          boosts.append("📚 Order Book")
            if signal.get("funding_boost"):     boosts.append("📉 Funding Squeeze")
            if signal.get("lunar_boost"):       boosts.append("🌙 Social Buzz")
            if signal.get("ema_boost"):         boosts.append("🔀 EMA Cross↑")
            if signal.get("oi_boost"):          boosts.append("📊 OI↑ Confirm")
            if signal.get("fg_extreme_fear"):   boosts.append(f"😱 Fear={self.fear_greed.value}")
            if signal.get("btc_weak"):          boosts.append(f"🟠 BTC{self.btc_filter.change_1h:+.1f}%")
            if signal.get("fg_extreme_greed"):  boosts.append(f"🤑 Greed={self.fear_greed.value}")
            if signal.get("oi_warning"):        boosts.append("⚠️ OI↑ Liquidation Risk")
            if signal_source == "binance_listing": boosts.append("📢 Binance Listed!")
            if signal.get("news_bullish"):         boosts.append("🟢 خبر إيجابي")
            boost_note = (" | " + " + ".join(boosts)) if boosts else ""
            src_tag = f" [{signal_source}]" if signal_source != "scan" else ""
            fg_line = f"🌡 F&G: {self.fear_greed.value}/100 {self.fear_greed.label} | BTC 1H: {self.btc_filter.change_1h:+.1f}%\n" if self.cfg.fear_greed_enabled else ""
            await self._send_tg(
                f"{emoji} <b>{signal['strategy']} — {symbol}</b>{src_tag}\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                f"💰 رأس المال: <code>${capital:.2f}</code>\n"
                f"📍 دخول: <code>{price:.6g}</code>\n"
                f"📊 RSI={signal['rsi']:.0f} | "
                f"Gain={signal['gain_pct']:.1f}% | Vol×{signal['vol_ratio']:.1f}{boost_note}\n"
                f"{fg_line}"
                "━━━━━━━━━━━━━━━━━━━━\n"
                f"🎯 TP1: <code>{targets['tp1']:.6g}</code>  (+{(targets['tp1']-price)/price*100:.1f}%)\n"
                f"🎯 TP2: <code>{targets['tp2']:.6g}</code>  (+{(targets['tp2']-price)/price*100:.1f}%)\n"
                f"🛡 SL:  <code>{targets['sl']:.6g}</code>  ({(targets['sl']-price)/price*100:.1f}%)\n"
                f"🤖 AI: {ai_vote}", "trade_open"
            )
            _log(f"[Orchestrator] ✅ {signal['strategy']} {symbol} @ {price:.6g} [{signal_source}]")

        finally:
            with self._processing_lock:
                self._processing.discard(symbol)

    async def _smart_report(self, session: aiohttp.ClientSession):
        balance = self.ex.free_usdt()
        monthly = self.db.get_monthly_summary()
        ai_text = await self.ai.smart_report(
            session, balance, self.slots.used, self.cfg.max_slots, monthly
        )
        slots_info = ""
        for s in self.slots.all():
            price  = self.ex.live_price(s.symbol)
            pnl    = (price - s.entry_price) / s.entry_price * 100 if s.entry_price else 0
            slots_info += f"  • {s.symbol} [{s.strategy}] {pnl:+.1f}% SL={s.sl_price:.5g}\n"

        text = (
            "🟦 <b>التقرير الذكي — v5</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"{ai_text}\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"💼 رصيد: <code>${balance:.2f}</code> | "
            f"Slots: <code>{self.slots.used}/{self.cfg.max_slots}</code>\n"
            f"📈 الشهر: <code>${monthly['pnl']:+.2f}</code> | "
            f"{monthly['total']} صفقة | Win {monthly['winrate']}%\n"
        )
        if slots_info:
            text += f"\n📊 الصفقات النشطة:\n{slots_info}"
        await self._send_tg(text)

    async def _missed_audit_loop(self):
        """تدقيق الفرص الفائتة: يسجّل أول مرة تجاوزت فيها عملة +3% (24h) وأعلى ارتفاع بعدها"""
        if os.environ.get("MISSED_AUDIT", "1") != "1":
            return
        min_vol = float(os.environ.get("MISSED_MIN_VOL_USD", "5000000"))
        first_min = float(os.environ.get("MISSED_FIRST_PCT", "3"))
        loop = asyncio.get_event_loop()
        skip = ("USDC", "FDUSD", "TUSD", "USDE", "DAI", "WBETH", "WBTC", "STETH", "BUSD", "USD1")
        await asyncio.sleep(90)
        _log(f"[Missed] 🔍 بدأ تدقيق الفرص الفائتة (حجم ≥ ${min_vol/1e6:.0f}M)")
        while True:
            try:
                tk = await loop.run_in_executor(None, self.ex.safe_fetch_tickers) or {}
                n = 0
                for sym, t in tk.items():
                    if not sym.endswith("/USDT"):
                        continue
                    base = sym.split("/")[0]
                    if base in skip or base.endswith(("UP", "DOWN", "3L", "3S", "5L", "5S")):
                        continue
                    try:
                        pct = float(t.get("percentage") or 0)
                        vol = float(t.get("quoteVolume") or 0)
                        px = float(t.get("last") or 0)
                    except Exception:
                        continue
                    if pct < first_min or vol < min_vol or px <= 0:
                        continue
                    self.db.execute(
                        "INSERT INTO missed_movers (symbol, day, first_pct, first_price, max_pct, max_price, max_at, vol) "
                        "VALUES (%s, (NOW() AT TIME ZONE 'UTC')::date, %s, %s, %s, %s, NOW(), %s) "
                        "ON CONFLICT (symbol, day) DO UPDATE SET "
                        "max_pct = GREATEST(missed_movers.max_pct, EXCLUDED.max_pct), "
                        "max_price = CASE WHEN EXCLUDED.max_pct > missed_movers.max_pct THEN EXCLUDED.max_price ELSE missed_movers.max_price END, "
                        "max_at = CASE WHEN EXCLUDED.max_pct > missed_movers.max_pct THEN NOW() ELSE missed_movers.max_at END, "
                        "vol = GREATEST(missed_movers.vol, EXCLUDED.vol)",
                        (sym, pct, px, pct, px, vol))
                    n += 1
            except Exception as e:
                _log(f"[Missed] ⚠️ {e}")
            await asyncio.sleep(180)

    async def _daily_summary_loop(self):
        """ملخص يومي (07:55 مسقط = 03:55 UTC): يُسجَّل في السجل وbot_cache لتقرأه المراجعة المجدولة"""
        import json as _json
        from datetime import datetime, timedelta, timezone
        loop = asyncio.get_event_loop()
        while True:
            try:
                now = datetime.now(timezone.utc)
                nxt = now.replace(hour=3, minute=55, second=0, microsecond=0)
                if nxt <= now:
                    nxt += timedelta(days=1)
                await asyncio.sleep((nxt - now).total_seconds())
                rows = self.db.execute(
                    "SELECT strategy, COALESCE(exit_type,'') AS ex, net_pnl_usd AS p FROM trades "
                    "WHERE closed_at > NOW() - INTERVAL '24 hours' AND net_pnl_usd IS NOT NULL "
                    "AND strategy NOT IN ('DUST','RESTORED') AND COALESCE(exit_type,'') NOT LIKE 'dust%%' "
                    "AND COALESCE(exit_type,'') NOT IN ('heal_dust','dead_coin_autoheal','reconcile_ghost')",
                    fetch=True) or []
                rows = [dict(r) if not isinstance(r, dict) else r for r in rows]
                by_s: dict = {}
                by_e: dict = {}
                for r in rows:
                    p = float(r["p"] or 0)
                    a = by_s.setdefault(r["strategy"], [0, 0, 0.0]); a[0] += 1; a[1] += 1 if p > 0 else 0; a[2] += p
                    b = by_e.setdefault(r["ex"] or "?", [0, 0.0]); b[0] += 1; b[1] += p
                sh = self.db.execute(
                    "SELECT reason, COUNT(*) AS n FROM shadow_signals WHERE created_at > NOW() - INTERVAL '24 hours' "
                    "GROUP BY reason ORDER BY n DESC LIMIT 8", fetch=True) or []
                openn = self.db.execute("SELECT COUNT(*) AS c FROM trades WHERE closed_at IS NULL "
                                        "AND strategy NOT IN ('DUST','RESTORED')", fetch=True) or []
                total = sum(float(r["p"] or 0) for r in rows)
                wins = sum(1 for r in rows if float(r["p"] or 0) > 0)
                summ = {
                    "day": (datetime.now(timezone.utc) + timedelta(hours=4)).strftime("%Y-%m-%d"),
                    "trades": len(rows), "wins": wins, "net_usd": round(total, 2),
                    "by_strategy": {k: {"n": v[0], "wins": v[1], "net": round(v[2], 2)} for k, v in by_s.items()},
                    "by_exit": {k: {"n": v[0], "net": round(v[1], 2)} for k, v in by_e.items()},
                    "rejected_top": {r["reason"]: int(r["n"]) for r in (dict(x) if not isinstance(x, dict) else x for x in sh)},
                    "open_now": int((dict(openn[0]) if openn and not isinstance(openn[0], dict) else (openn[0] if openn else {"c": 0}))["c"]),
                    "fear_greed": getattr(self.fear_greed, "value", None),
                }
                txt = _json.dumps(summ, ensure_ascii=False)
                _log(f"[DailySummary] {txt}")
                self.db.execute(
                    "INSERT INTO bot_cache (key, value, updated) VALUES (%s, %s, NOW()) "
                    "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated=NOW()",
                    (f"daily_summary:{summ['day']}", txt))
            except Exception as e:
                _log(f"[DailySummary] ⚠️ {e}")
                await asyncio.sleep(300)

    async def _s7_loop(self):
        """S7 — كاشف الانفجار المبكر: لقطة أسعار كل دقيقة، مستقل عن حلقة الفحص الرئيسية"""
        if os.environ.get("S7_ENABLED", "1") != "1":
            _log("[S7] معطّل (S7_ENABLED!=1)")
            return
        scanner = SnapshotScanner()
        seen: dict = {}
        cooldown = float(os.environ.get("S7_COOLDOWN_MIN", "30")) * 60
        cap = float(os.environ.get("S7_CAPITAL_USD", "15"))
        loop = asyncio.get_event_loop()
        await asyncio.sleep(45)
        _log(f"[S7] ⚡ بدأ كاشف الانفجار المبكر (حجم الصفقة ${cap:.0f})")
        connector = aiohttp.TCPConnector(limit=10, limit_per_host=4)
        async with aiohttp.ClientSession(connector=connector) as session:
            n = 0
            while True:
                try:
                    await asyncio.sleep(60)
                    tk = await loop.run_in_executor(None, self.ex.safe_fetch_tickers)
                    scanner.update(tk)
                    n += 1
                    if n % 30 == 0:
                        _log(f"[S7] 💓 {n} لقطة | مرشحون الآن: {len(scanner.candidates())}")
                    cands = scanner.candidates()
                    if not cands:
                        continue
                    balance = await loop.run_in_executor(None, self.ex.free_usdt)
                    mk = getattr(self.ex.exchange, "markets", None) or {}
                    for c in cands[:3]:
                        sym = c["symbol"]
                        if mk and sym not in mk:
                            continue
                        if time.time() - seen.get(sym, 0) < cooldown:
                            continue
                        if not self.slots.can_open(sym, balance):
                            break
                        seen[sym] = time.time()
                        _log(f"[S7⚡] مرشح {sym} +{c['chg15']:.1f}%/15د حجم×{c['ratio']:.1f} (سيولة ${c['qv']/1e6:.2f}M) — فحص...")
                        await self._process_symbol(
                            session, sym, cap,
                            signal_source=f"s7_snapshot_{c['chg15']:.1f}_{c['ratio']:.1f}",
                            free_usdt=balance,
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    _log(f"[S7] ⚠️ {type(e).__name__}: {e}")

    async def scan_loop(self):
        """
        الحلقة الرئيسية — محسّنة:
        1. كل دورة: تحديث SignalAggregator (Top Gainers + Trending + VolAnomaly)
        2. فحص العملات المرشّحة بالأولوية (أسرع بكثير من فحص 3000 عملة)
        3. فحص New Listings بشكل خاص
        """
        connector = aiohttp.TCPConnector(limit=20, limit_per_host=5)
        async with aiohttp.ClientSession(connector=connector) as session:
            scan_count    = 0
            new_listings_check_tick = 0
            heal_tick     = 0  # AutoHeal الدوري كل 5 دقائق


            while True:
                scan_count += 1
                heal_tick  += 1
                balance = self.ex.free_usdt()
                capital = self._calc_capital()
                slots_possible = int(balance // capital) if capital > 0 else 0
                _log(f"🔄 Scan #{scan_count} | صفقات={self.slots.used} | رصيد_حر=${balance:.2f} | يمكن_فتح={slots_possible}")
                _log(f"[Balance] ${balance:.2f} | حصة/صفقة: ${capital:.2f}")

                _log(f"[Debug] slots_possible={slots_possible} balance={balance:.4f} capital={capital:.4f} thresh={capital*0.8:.4f} cond1={slots_possible==0} cond2={balance < capital*0.8}")
                if slots_possible == 0 or balance < capital * 0.8:
                    _log(f"[Scan] رصيد حر ${balance:.2f} < ${capital:.2f} — انتظار")
                elif balance < capital * 0.5 and self.slots.used == 0:
                    _log(f"[Scan] رصيد ${balance:.2f} منخفض جداً")
                    # تنبيه للمستخدم بضرورة شحن الرصيد (مرة واحدة كل ساعة)
                    now_ts = time.time()
                    if now_ts - getattr(self, "_last_nofunds_alert", 0) > 3600:
                        self._last_nofunds_alert = now_ts
                        # فحص هل هناك فرص في السوق الآن
                        try:
                            safe_syms = [s for s in self.ex.SAFE_COINS
                                        if s.replace("/USDT","") not in self.ex._geo_blocked]
                            if safe_syms:
                                tickers_nf = await asyncio.get_event_loop().run_in_executor(
                                    None, self.ex.safe_fetch_tickers, safe_syms[:5]
                                )
                                top_coin = max(
                                    [(s, float(t.get("percentage") or 0))
                                     for s, t in (tickers_nf or {}).items()
                                     if float(t.get("percentage") or 0) > 0.5],
                                    key=lambda x: x[1], default=None
                                )
                                if top_coin:
                                    await self._send_tg(
                                        f"⚠️ <b>فرصة ضائعة — رصيد منخفض</b>\n"
                                        "━━━━━━━━━━━━━━━━━━━━\n"
                                        f"🚀 {top_coin[0]} +{top_coin[1]:.1f}% الآن\n"
                                        f"💼 رصيد حر: <code>${balance:.2f}</code>\n"
                                        f"📌 الحد الأدنى للصفقة: <code>${capital:.2f}</code>\n"
                                        "━━━━━━━━━━━━━━━━━━━━\n"
                                        "💡 يرجى شحن الرصيد للاستفادة من الفرص",
                                        "alert_nofunds"
                                    )
                        except Exception as nf_e:
                            _log(f"[NoFunds] ⚠️ {nf_e}")
                else:
                    # 1. تحديث مصادر الإشارات (الأصلية + الجديدة)
                    try:
                        await self.signals.refresh(session)
                    except Exception as e:
                        _log(f"[Signals] ⚠️ {e}")

                    # Binance Listing Monitor — أقوى إشارة
                    try:
                        binance_new = await self.binance.check(session)
                        for sym in binance_new:
                            if self.slots.can_open(sym, balance):
                                _log(f"[Binance📢] 🔥 شراء فوري: {sym}")
                                await self._process_symbol(
                                    session, sym, capital,
                                    signal_source="binance_listing",
                                    force_new_listing=True,
                                    free_usdt=balance
                                )
                    except Exception as e:
                        _log(f"[Binance📢] ⚠️ {e}")

                    try:
                        await self.events.refresh(session)
                        await self._shadow_update()
                    except Exception as e:
                        _log(f"[Events/Shadow] ⚠️ {e}")

                    for _src in (self.deriv, self.dex, self.stable):
                        try:
                            await _src.refresh(session)
                        except Exception as e:
                            _log(f"[Sources] ⚠️ {type(_src).__name__}: {e}")
                    await HEALTH.flush(self.cfg)

                    # تحديث Funding Rate
                    try:
                        await self.funding.refresh(session)
                    except Exception as e:
                        _log(f"[Funding] ⚠️ {e}")

                    # تحديث أخبار CryptoPanic
                    try:
                        await self.news.refresh(session)
                    except Exception as e:
                        _log(f"[News] ⚠️ {e}")

                    # تحديث LunarCrush
                    try:
                        await self.lunar.refresh(session)
                    except Exception as e:
                        _log(f"[LunarCrush] ⚠️ {e}")

                    # تحديث Fear & Greed Index
                    if self.cfg.fear_greed_enabled:
                        try:
                            await self.fear_greed.refresh(session)
                        except Exception as e:
                            _log(f"[FearGreed] ⚠️ {e}")

                    # تحديث BTC Trend Filter
                    if self.cfg.btc_filter_enabled:
                        try:
                            await asyncio.get_event_loop().run_in_executor(
                                None, self.btc_filter.refresh
                            )
                        except Exception as e:
                            _log(f"[BTCFilter] ⚠️ {e}")

                    # 2a. SAFE_COINS أولاً — شراء مباشر بدون فلاتر
                    if slots_possible > 0:
                        _log("[SafeScan] 🛡️ فحص SAFE_COINS أولاً...")
                        try:
                            # تنظيف cooldown القديمة (أكثر من 4 ساعات للـ SAFE_COINS)
                            now_cd = time.time()
                            SAFE_COOLDOWN = 14400  # 4 ساعات — منع تكرار WIF وأمثالها
                            self._closed_cooldown = {
                                s: t for s, t in self._closed_cooldown.items()
                                if now_cd - t < SAFE_COOLDOWN
                            }
                            # جلب tickers مباشر لـ SAFE_COINS (لا نعتمد على cache)
                            # تنظيف _session_bought القديمة (أكثر من 4 ساعات)
                            self._session_bought = {
                                s: t for s, t in self._session_bought.items()
                                if now_cd - t < SAFE_COOLDOWN
                            }
                            safe_symbols = [s for s in self.ex.SAFE_COINS
                                           if s.replace("/USDT","") not in self.ex._geo_blocked
                                           and self.slots.can_open(s, balance)
                                           and s not in self._closed_cooldown
                                           and s not in self._session_bought]
                            live_tickers = {}
                            if safe_symbols:
                                try:
                                    fetched = await asyncio.get_event_loop().run_in_executor(
                                        None, self.ex.safe_fetch_tickers, safe_symbols
                                    )
                                    live_tickers = fetched or {}
                                except Exception as et:
                                    _log(f"[SafeScan] ⚠️ fetch_tickers: {et}")
                                    # fallback للـ cache
                                    live_tickers = self.ex._tickers_cache or {}

                            safe_candidates = []
                            for sym in safe_symbols:
                                t = live_tickers.get(sym, {})
                                pct = float(t.get("percentage") or t.get("change") or 0)
                                vol_usd = float(t.get("quoteVolume") or 0)
                                price_s = float(t.get("last") or t.get("close") or 0)
                                _log(f"[SafeScan] {sym}: pct={pct:.2f}% vol=${vol_usd/1e6:.1f}M price={price_s:.6g}")
                                # شروط مشددة: gain >= 1.5% + حجم >= $2M + سعر موجود
                                # (قبل: 0.1% + $50K → كان يشتري WIF دائماً)
                                _cap_s = float(os.environ.get("S3_SAFE_MAX_24H", "8"))
                                if pct > _cap_s:
                                    _log(f"[SafeScan] 🚫 {sym} 24H={pct:.1f}% > {_cap_s:.0f}% — مطاردة، تخطي")
                                    continue
                                if pct >= 1.5 and vol_usd >= 2_000_000 and price_s > 0:
                                    safe_candidates.append((sym, pct, price_s))
                            # ── نفس بوابات S3: الخوف الشديد + هبوط BTC السريع ──
                            try:
                                _fg_s = int(self.fear_greed.value)
                                _b1s = float(self.btc_filter.change_1h)
                                if (self.cfg.fear_greed_enabled and self.cfg.s3_fear_pause_max > 0
                                        and 0 <= _fg_s <= self.cfg.s3_fear_pause_max and safe_candidates):
                                    _log(f"[SafeScan] 😱 الخوف الشديد {_fg_s}/100 — SAFE موقوف")
                                    safe_candidates = []
                                elif _b1s <= -float(os.environ.get("BTC_1H_DUMP_MAX", "1.5")) and safe_candidates:
                                    _log(f"[SafeScan] 🩸 BTC 1H={_b1s:+.1f}% — SAFE موقوف")
                                    safe_candidates = []
                            except Exception:
                                pass
                            safe_candidates.sort(key=lambda x: x[1], reverse=True)
                            if safe_candidates:
                                _log(f"[SafeScan] ✅ {len(safe_candidates)} SAFE_COIN — أعلاها: {safe_candidates[0][0]} {safe_candidates[0][1]:.1f}%")
                                for sym, pct, price_s in safe_candidates[:2]:
                                    if not self.slots.can_open(sym, balance):
                                        break
                                    if not self.slots.can_open(sym, balance):
                                        continue
                                    # ── RepeatFilter: لا تفتح نفس العملة أكثر من مرة في 24 ساعة ──
                                    try:
                                        _rc = self.db.execute(
                                            """SELECT COUNT(*) as cnt FROM trades
                                               WHERE symbol = %s
                                                 AND opened_at >= NOW() - INTERVAL '24 hours'
                                                 AND strategy NOT IN ('DUST','RESTORED')
                                                 AND COALESCE(exit_type,'') NOT LIKE 'dust%%'
                                                 AND COALESCE(exit_type,'') NOT IN ('heal_dust','dead_coin_autoheal','reconcile_ghost')""",
                                            (sym,), fetch=True
                                        )
                                        _cnt = int((_rc[0]["cnt"] if _rc else 0))
                                        if _cnt >= 1:
                                            _log(f"[SafeScan][RepeatFilter] 🚫 {sym} فُتحت {_cnt}× في 24h — تخطي")
                                            continue
                                    except Exception:
                                        pass
                                    _log(f"[SafeScan] 🛒 شراء مباشر: {sym} @ {price_s:.6g} gain={pct:.1f}%")
                                    result = await asyncio.get_event_loop().run_in_executor(
                                        None, self.ex.market_buy, sym, capital
                                    )
                                    if result:
                                        price_b = float(result["price"])
                                        qty     = float(result["qty"])
                                        signal = {"strategy": "S3", "rsi": 50, "gain_pct": pct,
                                                  "vol_ratio": 1.0, "price": price_b, "trigger": "SAFE",
                                                  "symbol": sym}
                                        targets = self.strategy.calc_targets(signal)
                                        tp1_oid = await asyncio.get_event_loop().run_in_executor(
                                            None, self.ex.place_limit_sell, sym, qty, targets["tp1"]
                                        )
                                        state = SlotState(
                                            symbol=sym, strategy="S3",
                                            signal_source="safe_coin_scan",
                                            entry_price=price_b, filled_qty=qty, remaining_qty=qty,
                                            capital=capital, sl_price=targets["sl"],
                                            tp1_price=targets["tp1"], tp2_price=targets["tp2"],
                                            tp3_price=targets["tp3"], tp1_order_id=tp1_oid or "",
                                            db_trade_id=None, highest_price=price_b,
                                        )
                                        trade_id = self.db.upsert_trade(
                                            sym, "S3", price_b, qty, float(capital),
                                            float(targets["sl"]), float(targets["tp1"]),
                                            float(targets["tp2"]), float(targets["tp3"]),
                                            ai_verdict="auto", tp1_order_id=tp1_oid or "",
                                            signal_source="safe_coin_scan"
                                        )
                                        if trade_id:
                                            state.db_trade_id = trade_id
                                        self.slots.occupy(state)
                                        # إعادة محاولة TP1 إذا فشل
                                        if not tp1_oid:
                                            _log(f"[SafeScan] ⚠️ TP1 order فشل — ستُعاد المحاولة")
                                            self.monitor.add_pending({
                                                "action": "place_tp",
                                                "symbol": sym,
                                            })
                                        await self._send_tg(
                                            f"🛡️ <b>S3 SAFE — {sym}</b>\n"
                                            "━━━━━━━━━━━━━━━━━━━━\n"
                                            f"💰 رأس المال: <code>${capital:.2f}</code>\n"
                                            f"📍 دخول: <code>{price_b:.6g}</code>\n"
                                            f"📊 24H gain={pct:.1f}%\n"
                                            "━━━━━━━━━━━━━━━━━━━━\n"
                                            f"🎯 TP1: <code>{targets['tp1']:.6g}</code>  (+{(targets['tp1']-price_b)/price_b*100:.1f}%)\n"
                                            f"🎯 TP2: <code>{targets['tp2']:.6g}</code>  (+{(targets['tp2']-price_b)/price_b*100:.1f}%)\n"
                                            f"🛡 SL:  <code>{targets['sl']:.6g}</code>  ({(targets['sl']-price_b)/price_b*100:.1f}%)", "trade_open"
                                        )
                                        self._session_bought[sym] = time.time()
                                        self._closed_cooldown[sym] = time.time()  # cooldown فوري
                                        _log(f"[SafeScan] ✅ صفقة ناجحة: {sym} @ {price_b:.6g}")
                                    else:
                                        _log(f"[SafeScan] ❌ فشل شراء {sym}")
                            else:
                                _log(f"[SafeScan] ℹ️ لا SAFE_COIN بـ gain >0.1% الآن (فحص {len(safe_symbols)} عملة)")
                        except Exception as e:
                            _log(f"[SafeScan] ⚠️ {e}")

                    # 2b-S5. Top Gainers Momentum من Binance (كل 3 دقائق — أسرع)
                    now_s5 = time.time()
                    if not hasattr(self, "_last_s5_scan"):
                        self._last_s5_scan = 0
                    _s5_elapsed = now_s5 - self._last_s5_scan
                    _s5_can = self.slots.can_open("__check__", balance)
                    _log(f"[S5-Debug] elapsed={_s5_elapsed:.0f}s (need 180) | can_open={_s5_can} | slots={self.slots.used}/{self.cfg.max_slots} | bal={balance:.2f}")
                    if _s5_elapsed >= 180 and _s5_can:
                        self._last_s5_scan = now_s5
                        try:
                            _log("[S5] 🔍 فحص Top Gainers من Binance...")
                            s5_gainers = await asyncio.get_event_loop().run_in_executor(
                                None, self.ex.fetch_binance_top_gainers,
                                3.0,       # min_pct: خُفِّف من 5% إلى 3% للدخول مبكراً
                                500_000,   # min_vol: خُفِّف من $2M إلى $500K
                                30         # count: أعلى 30 عملة
                            )
                            for g in s5_gainers:
                                if not self.slots.can_open(g["symbol"], balance):
                                    break
                                _s5_cap = float(os.environ.get("S5_MAX_GAIN_PCT", "60"))
                                if g["change_pct"] > _s5_cap:
                                    _log(f"[QualityGate] 🚀 {g['symbol']} S5 +{g['change_pct']:.0f}% > {_s5_cap:.0f}% — انفجار سعري — تخطي")
                                    continue
                                # ── إيقاف S5 عند الخوف الشديد ──
                                try:
                                    _s5_fp = int(os.environ.get("S5_FEAR_PAUSE_MAX", "10"))
                                    _fg5 = int(self.fear_greed.value)
                                    if _s5_fp > 0 and self.cfg.fear_greed_enabled and 0 <= _fg5 <= _s5_fp:
                                        _log(f"[QualityGate] 😱 S5 موقوف — الخوف الشديد {_fg5}/100 ≤ {_s5_fp}")
                                        break
                                except Exception:
                                    pass
                                # ── الدخول بعد أول تراجع، لا على القمة ──
                                _pb = float(os.environ.get("S5_PULLBACK_PCT", "1.5"))
                                if _pb > 0:
                                    try:
                                        _df5 = await asyncio.get_event_loop().run_in_executor(
                                            None, self.ex.fetch_ohlcv, g["symbol"], "5m", 14)
                                        if _df5 is not None and len(_df5) >= 6:
                                            _hi = float(_df5["high"].iloc[:-1].max())
                                            _cur = float(_df5["close"].iloc[-1])
                                            _last = _df5.iloc[-2]
                                            _pull = (_hi - _cur) / _hi * 100 if _hi > 0 else 0
                                            _bounce = float(_last["close"]) >= float(_last["open"])
                                            if _pull < _pb or not _bounce:
                                                _log(f"[QualityGate] ⏳ {g['symbol']} S5 على القمة (تراجع {_pull:.1f}% < {_pb:.1f}% أو لا ارتداد) — انتظار")
                                                continue
                                    except Exception as _pe:
                                        _log(f"[QualityGate] ⚠️ فحص تراجع S5 {g['symbol']}: {_pe}")
                                _log(f"[S5] 🚀 {g['symbol']} +{g['change_pct']:.1f}% — فحص إشارة...")
                                await self._process_symbol(
                                    session, g["symbol"], capital,
                                    signal_source=f"s5_top_gainer_{g['change_pct']:.1f}pct",
                                    free_usdt=balance
                                )
                        except Exception as e5:
                            _log(f"[S5] ⚠️ {e5}")

                    # 2c-S6. كشف الحركة المبكرة (1h gainers) — كل دقيقتين
                    # يصطاد العملات التي ارتفعت 2%+ خلال الساعة الأخيرة فقط (قبل الجميع)
                    now_s6 = time.time()
                    if not hasattr(self, "_last_s6_scan"):
                        self._last_s6_scan = 0
                    if now_s6 - self._last_s6_scan >= 120 and self.slots.can_open("__check__", balance):
                        self._last_s6_scan = now_s6
                        try:
                            _log("[S6] 🔭 فحص الحركات المبكرة (1h gainers)...")
                            s6_gainers = await asyncio.get_event_loop().run_in_executor(
                                None, self.ex.fetch_early_movers
                            )
                            for g in (s6_gainers or []):
                                if not self.slots.can_open(g["symbol"], balance):
                                    break
                                _log(f"[S6🔭] {g['symbol']} +{g['change_1h']:.1f}%/1h vol×{g['vol_ratio']:.1f} — فحص إشارة...")
                                await self._process_symbol(
                                    session, g["symbol"], capital,
                                    signal_source=f"s6_early_mover_{g['change_1h']:.1f}pct_1h",
                                    free_usdt=balance
                                )
                        except Exception as e6:
                            _log(f"[S6] ⚠️ {e6}")

                    # 2c. الحصول على العملات المرشّحة مرتّبة
                    priority_syms = self.signals.get_priority_symbols()

                    if priority_syms:
                        _log(f"[Scan] 🎯 فحص {len(priority_syms)} عملة مرشّحة")
                        # فحص العملات ذات الأولوية العالية — batch صغير لتجنب pool overflow
                        BATCH = 5
                        for i in range(0, len(priority_syms), BATCH):
                            if not self.slots.can_open("__check__", balance):
                                break
                            batch = priority_syms[i:i+BATCH]
                            tasks = [
                                self._process_symbol(
                                    session, sym, capital,
                                    signal_source=f"priority_score_{score:.0f}",
                                    free_usdt=balance
                                )
                                for sym, score in batch
                            ]
                            await asyncio.gather(*tasks, return_exceptions=True)
                    else:
                        # Fallback: فحص عشوائي من السوق الكامل
                        _log("[Scan] ⚠️ لا مرشحين — فحص عشوائي")
                        try:
                            markets = self.ex.exchange.markets
                            symbols = [
                                s for s in markets
                                if s.endswith("/USDT")
                                and markets[s].get("active", True)
                                and markets[s].get("type", "spot") == "spot"
                            ]
                            random.shuffle(symbols)
                            BATCH = 20
                            for i in range(0, min(len(symbols), 200), BATCH):
                                if not self.slots.can_open("__check__", balance):
                                    break
                                batch = symbols[i:i+BATCH]
                                tasks = [
                                    self._process_symbol(session, sym, capital, free_usdt=balance)
                                    for sym in batch
                                ]
                                await asyncio.gather(*tasks, return_exceptions=True)
                        except Exception as e:
                            _log(f"[Scan] ❌ {e}")

                    # 3. فحص New Listings كل 5 دورات
                    new_listings_check_tick += 1
                    if new_listings_check_tick >= 5:
                        new_listings_check_tick = 0
                        new_syms = self.signals._new_listings_seen.copy()
                        for sym in new_syms:
                            if not self.slots.can_open(sym, balance):
                                break
                            if self.slots.get(sym):
                                continue
                            await self._process_symbol(
                                session, sym, capital,
                                signal_source="new_listing",
                                force_new_listing=True,
                                free_usdt=balance
                            )

                # 4. AutoHeal الدوري كل 5 دورات (≈ 5 دقائق)
                # يكتشف الأرصدة غير المسجلة ويضيفها للDB والـ slots
                if heal_tick >= 5:
                    heal_tick = 0
                    try:
                        _log("[HealCycle] 🔄 AutoHeal دوري...")
                        healer_cycle = AutoHeal(self.cfg, self.ex, self.slots, self.db)
                        heal_actions = await asyncio.get_event_loop().run_in_executor(
                            None, healer_cycle.run
                        )
                        # إشعار Telegram فقط إذا كان هناك إجراءات جديدة
                        new_registrations = [a for a in heal_actions if "→ أُضيف" in a or "RESTORED" in a or "غبار" in a]
                        if new_registrations:
                            msg = "🔧 <b>AutoHeal — أرصدة اكتُشفت</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                            for act in new_registrations[:8]:
                                msg += f"• {act}\n"
                            await self._send_tg(msg, "misc")
                            _log(f"[HealCycle] ✅ {len(new_registrations)} رصيد جديد مُسجّل")
                    except Exception as he:
                        _log(f"[HealCycle] ❌ {he}")

                # (Smart Report معطّل — إشعارات الصفقات فقط)

                await asyncio.sleep(self.cfg.scan_interval_min * 60)

    async def run(self):
        _log("=" * 60)
        _log("🚀 MEXC Scalping Bot v5 — Ultra Rocket Edition")
        _log("=" * 60)

        healer  = AutoHeal(self.cfg, self.ex, self.slots, self.db)
        actions = healer.run()

        # اختبار SAFE_COINS عند البدء لاكتشاف المحجوب منها
        _log("[Startup] 🧪 اختبار SAFE_COINS من Railway IP...")
        verified_safe = []
        for sym in list(self.ex.SAFE_COINS):
            base = sym.replace("/USDT", "")
            try:
                # fetch_order_book بدلاً من شراء حقيقي
                ob = self.ex.exchange.fetch_order_book(sym, limit=1)
                if ob and ob.get("asks"):
                    verified_safe.append(sym)
                    _log(f"[Startup] ✅ {sym} متاح")
                else:
                    self.ex._geo_blocked.add(base)
                    _log(f"[Startup] ⛔ {sym} محجوب — أُضيف للـ blacklist")
            except Exception as e:
                err = str(e)
                if "11444" in err or "70015" in err or "10007" in err:
                    self.ex._geo_blocked.add(base)
                    _log(f"[Startup] ⛔ {sym} محجوب ({err[:60]})")
                else:
                    verified_safe.append(sym)  # خطأ آخر، لا نحذفه
                    _log(f"[Startup] ⚠️ {sym} خطأ غير حجب: {err[:60]}")
        # تحديث SAFE_COINS بالمتاح فقط
        self.ex.SAFE_COINS = verified_safe
        _log(f"[Startup] 🛡️ SAFE_COINS المتاحة: {verified_safe}")

        # لا إشعار عند البداية — فقط صفقات وتنبيهات مهمة
        _log("[TG] ✅ Bot بدأ — إشعارات الصفقات فقط")

        async with aiohttp.ClientSession() as tg_session:
            monitor_task      = asyncio.create_task(self.monitor.start())
            tg_cmd_task       = asyncio.create_task(self.tg_cmd.start(tg_session))
            watchlist_task    = asyncio.create_task(self.tg_cmd.watchlist_monitor(tg_session))
            daily_report_task = asyncio.create_task(self.tg_cmd.daily_report_task(tg_session))
            pos_review_task   = asyncio.create_task(self.tg_cmd.open_positions_review_task(tg_session))
            s7_task           = asyncio.create_task(self._s7_loop())
            missed_task       = asyncio.create_task(self._missed_audit_loop())
            summary_task      = asyncio.create_task(self._daily_summary_loop())
            # أعطِ الـ tasks فرصة للبدء قبل scan_loop
            await asyncio.sleep(2)
            _log("[Run] ✅ كل المهام بدأت — بدء scan_loop")
            try:
                await self.scan_loop()
            finally:
                self.monitor.stop()
                self.tg_cmd.stop()
                monitor_task.cancel()
                tg_cmd_task.cancel()
                watchlist_task.cancel()
                daily_report_task.cancel()
                pos_review_task.cancel()
                s7_task.cancel()
                missed_task.cancel()
                summary_task.cancel()


# ══════════════════════════════════════════════════════════════
# ENTRY POINT
# ══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    cfg = Config()
    bot = Orchestrator(cfg)
    asyncio.run(bot.run())
