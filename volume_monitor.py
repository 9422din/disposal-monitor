#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Fugle 處置股量價監控器 v1.3

策略：
1. 追蹤每檔股票當日最高價與最低價。
2. 最新成交價相對當日最高價回檔 >= 3.5%，啟動新低爆量監控。
3. 新低爆量通知：原本「創新低＋本根 2 倍均量＋本根量能前 12%」保留；
   另增加「本根創新低＋前一或前兩根量能位於今日前 12%」。
4. 首次觸及跌停與首次打開跌停各通知一次；後續再次跌停／打開不通知。
5. 盤中最低價反彈 2.5% 與 5% 時各通知一次，以結算的 1 分 K 最高價判斷是否曾觸及。
6. 每檔每日的新低爆量、跌停／打開、反彈通知各自獨立控管。

v1.2 原有變更：
- 新增「盤中新低」與「量能前 12%」條件，爆量倍數 1.5 → 2.0。
- 連線後用 REST 回補今天已完成的 1 分 K（/intraday/candles），
  中途啟動或重連也能從開盤算起。
- 回補 K 棒與即時成交的量單位可能不同（股／張）：程式會拿第一根完整收到的
  即時 K 棒對照 REST 同一分鐘，自動推算並換算；校正完成前不發訊號。
  比例不是 1 或 1000 時會推播警告並停用依賴回補資料的判斷。

v1.1 變更：重連退避與致命錯誤處理、計時器結算 K 棒、13:35 主動關閉連線、
公開 log 不印行情、Telegram 背景發送、SYMBOLS 環境變數。

使用限制：免費方案 WebSocket 為 5 個訂閱、1 條連線。
同一把金鑰請只在「一個地方」執行（電腦、雲端擇一），否則會超過連線數上限。
"""

from __future__ import annotations

import csv
import json
import logging
import math
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, date, time as dtime, timedelta
from pathlib import Path
from threading import Lock
from typing import Any, Optional
from zoneinfo import ZoneInfo

import requests
import websocket

try:
    from dotenv import load_dotenv
except ImportError:  # 雲端不一定安裝 python-dotenv
    load_dotenv = None

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
LOG_DIR = ROOT / "logs"
CONFIG_PATH = ROOT / "config.json"
TZ = ZoneInfo("Asia/Taipei")

WS_URL = "wss://api.fugle.tw/marketdata/v1.0/stock/streaming"
REST_URL = "https://api.fugle.tw/marketdata/v1.0/stock"
MAX_SYMBOLS = 5   # 免費方案 WebSocket 訂閱上限


def env_flag(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


IN_ACTIONS = bool(os.getenv("GITHUB_ACTIONS"))
QUIET_LOG = env_flag("QUIET_LOG", IN_ACTIONS)               # 公開 log 不印行情數字
EXIT_AFTER_CLOSE = env_flag("EXIT_AFTER_CLOSE", IN_ACTIONS)  # 收盤後結束程式
STARTUP_NOTIFY = env_flag("STARTUP_NOTIFY", True)            # 每天訂閱成功後推播一次

# 可由環境變數覆寫
DRAWDOWN_TRIGGER = float(os.getenv("DRAWDOWN_TRIGGER", "0.035"))
VOLUME_MULTIPLIER = float(os.getenv("VOLUME_MULTIPLIER", "2.0"))
RANK_TOP_PCT = float(os.getenv("RANK_TOP_PCT", "0.12"))     # 量能須在今日有成交 1 分 K 的前 12%
MIN_BARS_FOR_RANK = int(os.getenv("MIN_BARS_FOR_RANK", "10"))  # 累積不足就不判斷
REQUIRE_NEW_LOW = env_flag("REQUIRE_NEW_LOW", True)         # 該根必須創盤中新低
BASELINE_BARS = int(os.getenv("BASELINE_BARS", "10"))

MARKET_START = dtime(9, 0)
MARKET_END = dtime(13, 30)
CONNECT_START = dtime(8, 45)
DISCONNECT_AFTER = dtime(13, 35)

FLUSH_GRACE_SECONDS = 3        # 分鐘結束後多等幾秒再結算，容納網路延遲
STALE_GAP_SECONDS = 60         # 斷線超過這麼久，重連時丟棄未完成 K 棒
BACKOFF_START = 5
BACKOFF_MAX = 300
HEALTHY_SESSION_SECONDS = 60   # 連線並驗證成功且維持這麼久，才重置退避
MAX_ERRORS_PER_CONNECTION = 3

DATA_DIR.mkdir(exist_ok=True)
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_DIR / "monitor.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("volume-monitor")

stop_requested = False


def taipei_now() -> datetime:
    return datetime.now(TZ)


def day_string() -> str:
    return taipei_now().strftime("%Y%m%d")


def data_log(level: int, public_msg: str, full_msg: str) -> None:
    """公開 log 模式只印不含行情數字的版本。"""
    logger.log(level, public_msg if QUIET_LOG else full_msg)


def load_symbols() -> list[str]:
    env_symbols = os.getenv("SYMBOLS", "").strip()
    if env_symbols:
        raw = env_symbols.replace("，", ",").split(",")
    else:
        if not CONFIG_PATH.exists():
            raise FileNotFoundError(
                f"找不到設定檔 {CONFIG_PATH}，也沒有設定環境變數 SYMBOLS"
            )
        raw = json.loads(CONFIG_PATH.read_text(encoding="utf-8")).get("symbols", [])
    symbols = list(dict.fromkeys(str(x).strip() for x in raw if str(x).strip()))
    if not symbols:
        raise ValueError("尚未設定股票代碼（SYMBOLS 或 config.json 的 symbols）")
    if len(symbols) > MAX_SYMBOLS:
        raise ValueError(f"最多只能設定 {MAX_SYMBOLS} 檔，目前有 {len(symbols)} 檔")
    for symbol in symbols:
        if not symbol.isdigit():
            raise ValueError(f"股票代碼格式不正確：{symbol}")
    return symbols


def append_csv(path: Path, headers: list[str], row: dict[str, Any]) -> None:
    exists = path.exists()
    with path.open("a", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        if not exists:
            writer.writeheader()
        writer.writerow(row)


def send_telegram(text: str) -> bool:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        logger.warning("尚未設定 Telegram，訊號只寫入 logs，不會推播手機。")
        return False
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=10,
        )
        response.raise_for_status()
        return True
    except Exception as exc:
        # 例外訊息可能含帶 token 的網址，只記錄類型
        logger.error("Telegram 通知發送失敗：%s", type(exc).__name__)
        return False


def send_telegram_async(text: str) -> None:
    threading.Thread(target=send_telegram, args=(text,), daemon=True).start()


class FatalError(Exception):
    """不應重試的錯誤（驗證失敗、訂閱數超限等）。"""


@dataclass
class MinuteBar:
    minute: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    trades: int = 0
    backfilled: bool = False   # 由 REST 回補（非即時成交組成）
    scaled: bool = True        # 量是否已換算成即時成交的單位

    def update(self, price: float, size: float) -> None:
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        self.volume += size
        self.trades += 1


@dataclass
class SymbolState:
    symbol: str
    day: date
    day_high: float = 0.0
    day_low: float = 0.0
    limit_down_price: Optional[float] = None
    limit_price_day: Optional[date] = None
    limit_down_seen: bool = False
    limit_open_notified: bool = False
    rebound_25_notified: bool = False
    rebound_5_notified: bool = False
    armed: bool = False
    notified: bool = False
    trigger_time: Optional[datetime] = None
    trigger_price: Optional[float] = None
    current_bar: Optional[MinuteBar] = None
    last_finalized: Optional[datetime] = None
    bars: list = field(default_factory=list)   # 今日所有「有成交」且已結算的 1 分 K（由舊到新）
    units_ok: bool = True                      # 回補 K 棒的量單位是否已確認
    lock: Lock = field(default_factory=Lock)


class VolumeMonitor:
    def __init__(self, symbols: list[str]):
        self.states = {s: SymbolState(symbol=s, day=taipei_now().date()) for s in symbols}
        self.api_key = os.getenv("FUGLE_API_KEY", "").strip()
        if not self.api_key:
            raise RuntimeError("請設定 FUGLE_API_KEY（.env 或環境變數）")
        self.ws_app: Optional[websocket.WebSocketApp] = None
        self.authenticated = False
        self.session_authenticated = False
        self.fatal: Optional[str] = None
        self.error_count = 0
        self.disconnected_at: Optional[float] = None
        self.startup_notified_day: Optional[date] = None
        self.unit_ratio: Optional[float] = None      # 回補 K 棒量 ÷ 即時成交量（1 或 1000）
        self.connected_minute: Optional[datetime] = None
        self.calibrating = False
        self.calibration_warned = False

    # ---------- 每日重置 ----------
    def reset_if_new_day(self, state: SymbolState, event_dt: datetime) -> None:
        event_day = event_dt.date()
        if state.day != event_day:
            state.day = event_day
            state.day_high = 0.0
            state.day_low = 0.0
            state.limit_down_price = None
            state.limit_price_day = None
            state.limit_down_seen = False
            state.limit_open_notified = False
            state.rebound_25_notified = False
            state.rebound_5_notified = False
            state.armed = False
            state.notified = False
            state.trigger_time = None
            state.trigger_price = None
            state.current_bar = None
            state.last_finalized = None
            state.bars.clear()
            state.units_ok = True

    # ---------- 回補今日 K 棒 ----------
    def fetch_candles(self, symbol: str) -> list[dict[str, Any]]:
        """取得今日 1 分 K（REST）。回傳由舊到新的 dict 清單。"""
        r = requests.get(
            f"{REST_URL}/intraday/candles/{symbol}",
            params={"timeframe": "1"},
            headers={"X-API-KEY": self.api_key},
            timeout=10,
        )
        if r.status_code == 429:
            raise RuntimeError("429")
        r.raise_for_status()
        out = []
        for c in r.json().get("data", []):
            try:
                minute = datetime.fromisoformat(str(c["date"]).replace("Z", "+00:00")).astimezone(TZ)
                out.append({
                    "minute": minute.replace(second=0, microsecond=0),
                    "open": float(c["open"]), "high": float(c["high"]),
                    "low": float(c["low"]), "close": float(c["close"]),
                    "volume": float(c.get("volume") or 0),
                })
            except (KeyError, TypeError, ValueError):
                continue
        out.sort(key=lambda x: x["minute"])
        return out

    def fetch_limit_down_price(self, symbol: str) -> Optional[float]:
        """取得 Fugle 提供的當日跌停價，不自行推算。"""
        r = requests.get(
            f"{REST_URL}/intraday/ticker/{symbol}",
            headers={"X-API-KEY": self.api_key},
            timeout=10,
        )
        r.raise_for_status()
        value = r.json().get("limitDownPrice")
        return float(value) if value not in (None, "") else None

    def ensure_limit_down_price(self, symbol: str, state: SymbolState) -> None:
        today = taipei_now().date()
        if state.limit_price_day == today:
            return
        try:
            value = self.fetch_limit_down_price(symbol)
            with state.lock:
                state.limit_down_price = value
                state.limit_price_day = today
            if value is None:
                logger.warning("%s Fugle 未提供跌停價，今天略過跌停通知", symbol)
            else:
                logger.info("%s 當日跌停價已取得", symbol)
        except Exception as exc:
            logger.warning("%s 取得跌停價失敗：%s", symbol, type(exc).__name__)

    def fallback_day_high(self, symbol: str, state: SymbolState) -> None:
        try:
            r = requests.get(
                f"{REST_URL}/intraday/quote/{symbol}",
                headers={"X-API-KEY": self.api_key}, timeout=10,
            )
            r.raise_for_status()
            quote = r.json()
            high = quote.get("highPrice")
            low = quote.get("lowPrice")
            with state.lock:
                if high:
                    state.day_high = max(state.day_high, float(high))
                if low:
                    state.day_low = min(state.day_low, float(low)) if state.day_low else float(low)
        except Exception as exc:
            logger.warning("%s 補回當日最高價失敗：%s", symbol, type(exc).__name__)

    def backfill_today(self) -> None:
        """連線後回補今天已完成的 1 分 K，讓「盤中新低」與「量能排名」從開盤算起。"""
        now = taipei_now()
        if now.time() < MARKET_START:
            return
        cutoff = now.replace(second=0, microsecond=0)   # 目前這分鐘尚未結束，不回補
        for symbol, state in self.states.items():
            with state.lock:
                self.reset_if_new_day(state, now)
            self.ensure_limit_down_price(symbol, state)
            try:
                candles = self.fetch_candles(symbol)
            except Exception as exc:
                logger.warning("%s 回補今日 K 棒失敗：%s", symbol, type(exc).__name__)
                self.fallback_day_high(symbol, state)
                continue
            traded = [c for c in candles
                      if c["volume"] > 0 and c["minute"] < cutoff
                      and c["minute"].time() >= MARKET_START]
            with state.lock:
                self.reset_if_new_day(state, now)
                if candles:
                    state.day_high = max(state.day_high, max(c["high"] for c in candles))
                    lows = [c["low"] for c in candles if c["volume"] > 0]
                    if lows:
                        state.day_low = min(state.day_low, min(lows)) if state.day_low else min(lows)
                has_live = any(not b.backfilled for b in state.bars)
                if self.unit_ratio is None and has_live:
                    continue   # 單位尚未校正，保留已有的即時 K 棒，避免混用單位
                if not traded:
                    continue
                ratio = self.unit_ratio
                state.bars = [
                    MinuteBar(c["minute"], c["open"], c["high"], c["low"], c["close"],
                              c["volume"] / ratio if ratio else c["volume"], 0,
                              backfilled=True, scaled=ratio is not None)
                    for c in traded
                ]
                state.last_finalized = cutoff - timedelta(minutes=1)
                state.units_ok = ratio is not None
            data_log(logging.INFO, f"{symbol} 已回補今日 K 棒",
                     f"{symbol} 已回補今日 {len(traded)} 根有成交的 1 分 K")
            time.sleep(0.3)

    # ---------- 量單位校正 ----------
    @staticmethod
    def snap_ratio(ratio: float) -> Optional[float]:
        for target in (1.0, 1000.0, 0.001):
            if abs(ratio / target - 1) <= 0.05:
                return target
        return None

    def maybe_calibrate(self, state: SymbolState, bar: MinuteBar) -> None:
        """用「完整收到的即時 K 棒」對照 REST 同一分鐘 K 線，推算兩邊的量單位比例。"""
        if self.unit_ratio is not None or self.calibrating or self.calibration_warned:
            return
        if self.connected_minute is None or bar.minute <= self.connected_minute or bar.volume <= 0:
            return
        self.calibrating = True
        threading.Thread(
            target=self._calibrate, args=(state.symbol, bar.minute, bar.volume), daemon=True
        ).start()

    def _calibrate(self, symbol: str, minute: datetime, live_volume: float) -> None:
        try:
            match = None
            for _ in range(3):
                time.sleep(10)
                try:
                    candles = self.fetch_candles(symbol)
                except Exception:
                    continue
                match = next((c for c in candles if c["minute"] == minute and c["volume"] > 0), None)
                if match:
                    break
            if not match:
                return
            raw_ratio = match["volume"] / live_volume
            ratio = self.snap_ratio(raw_ratio)
            if ratio is None:
                self.calibration_warned = True
                logger.warning("量單位比例 %.4f 不在預期值（1 或 1000）", raw_ratio)
                send_telegram_async(
                    f"⚠️ 量價監控：回補 K 棒與即時成交的量對不上（比例 {raw_ratio:.4f}），"
                    f"今天依賴回補資料的判斷已停用，請檢查。"
                )
                return
            self.unit_ratio = ratio
            for st in self.states.values():
                with st.lock:
                    for b in st.bars:
                        if b.backfilled and not b.scaled:
                            b.volume /= ratio
                            b.scaled = True
                    st.units_ok = True
            logger.info("量單位校正完成：回補 K 棒 ÷ 即時成交 = %g", ratio)
        except Exception:
            logger.exception("量單位校正例外")
        finally:
            self.calibrating = False

    # ---------- 資料儲存 ----------
    def save_tick(self, state: SymbolState, dt: datetime, price: float, size: float) -> None:
        drawdown = (
            round((state.day_high - price) / state.day_high * 100, 4)
            if state.day_high else 0
        )
        append_csv(
            DATA_DIR / f"trades_{day_string()}.csv",
            ["time", "symbol", "price", "size", "day_high", "drawdown_pct", "armed"],
            {
                "time": dt.isoformat(), "symbol": state.symbol, "price": price,
                "size": size, "day_high": state.day_high,
                "drawdown_pct": drawdown, "armed": state.armed,
            },
        )

    # ---------- 結算 1 分 K ----------
    def close_current_bar(self, state: SymbolState) -> None:
        """結算目前的 K 棒（呼叫前須持有 state.lock）。"""
        bar = state.current_bar
        if bar is None:
            return
        state.current_bar = None
        state.last_finalized = bar.minute
        self.finalize_bar(state, bar)

    def finalize_bar(self, state: SymbolState, bar: MinuteBar) -> None:
        append_csv(
            DATA_DIR / f"bars_{day_string()}.csv",
            ["minute", "symbol", "open", "high", "low", "close", "volume", "trades"],
            {
                "minute": bar.minute.isoformat(), "symbol": state.symbol,
                "open": bar.open, "high": bar.high, "low": bar.low,
                "close": bar.close, "volume": bar.volume, "trades": bar.trades,
            },
        )

        # 先納入這根 K 棒的最低價，再以最高價檢查是否曾觸及反彈門檻。
        if state.day_low <= 0 or bar.low < state.day_low:
            state.day_low = bar.low
        self.check_rebound_alerts(state, bar)

        # 爆量訊號：原條件保留，另增加「創新低＋前兩根任一根量能前 12%」。
        if (state.armed and not state.notified and state.units_ok
                and len(state.bars) >= max(BASELINE_BARS, MIN_BARS_FOR_RANK - 1)):
            self.check_signal(state, bar)

        state.bars.append(bar)
        self.maybe_calibrate(state, bar)

    def check_rebound_alerts(self, state: SymbolState, bar: MinuteBar) -> None:
        if state.day_low <= 0:
            return

        rebound = (bar.high / state.day_low) - 1.0
        event_time = bar.minute + timedelta(minutes=1)

        if rebound >= 0.025 and not state.rebound_25_notified:
            state.rebound_25_notified = True
            message = (
                f"📈 處置股量價監控：低點反彈 2.5%\n"
                f"股票：{state.symbol}\n"
                f"時間：{event_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"盤中最低價：{state.day_low:.2f}\n"
                f"本根 1 分 K 最高價：{bar.high:.2f}\n"
                f"反彈幅度：{rebound * 100:.2f}%"
            )
            data_log(logging.WARNING, f"{state.symbol} 低點反彈 2.5% 已推播",
                     message.replace("\n", " | "))
            send_telegram_async(message)

        if rebound >= 0.05 and not state.rebound_5_notified:
            state.rebound_5_notified = True
            message = (
                f"🚀 處置股量價監控：低點反彈 5%\n"
                f"股票：{state.symbol}\n"
                f"時間：{event_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"盤中最低價：{state.day_low:.2f}\n"
                f"本根 1 分 K 最高價：{bar.high:.2f}\n"
                f"反彈幅度：{rebound * 100:.2f}%"
            )
            data_log(logging.WARNING, f"{state.symbol} 低點反彈 5% 已推播",
                     message.replace("\n", " | "))
            send_telegram_async(message)

    def check_signal(self, state: SymbolState, bar: MinuteBar) -> None:
        prior = state.bars
        baseline = sum(b.volume for b in prior[-BASELINE_BARS:]) / BASELINE_BARS
        ratio = (bar.volume / baseline) if baseline > 0 else 0.0
        prev_low = min(b.low for b in prior)
        n = len(prior) + 1  # 含目前這根
        rank = sum(1 for b in prior if b.volume > bar.volume) + 1
        cutoff_rank = max(1, math.floor(RANK_TOP_PCT * n))

        is_new_low = bar.low < prev_low
        cond_low = is_new_low if REQUIRE_NEW_LOW else True
        cond_ratio = baseline > 0 and ratio >= VOLUME_MULTIPLIER
        cond_rank = n >= MIN_BARS_FOR_RANK and rank <= cutoff_rank
        original_signal = cond_low and cond_ratio and cond_rank

        # 新增條件：目前這根創新低，且前一或前兩根 K 棒有任一根位於當日量能前 12%。
        # 排名母體包含目前這根 K 棒，與原本「今日所有有成交 1 分 K」一致。
        recent_burst_bar = None
        if is_new_low and n >= MIN_BARS_FOR_RANK:
            all_bars = prior + [bar]
            for candidate in prior[-2:]:
                candidate_rank = 1 + sum(
                    1 for other in all_bars if other.volume > candidate.volume
                )
                if candidate_rank <= cutoff_rank:
                    recent_burst_bar = candidate
                    break

        delayed_volume_signal = recent_burst_bar is not None
        if not (original_signal or delayed_volume_signal):
            return

        state.notified = True
        event_time = bar.minute + timedelta(minutes=1)
        drawdown = ((state.day_high - bar.close) / state.day_high * 100) if state.day_high else 0
        if original_signal and delayed_volume_signal:
            reason = "本根創新低且本根／前兩根符合量能條件"
        elif original_signal:
            reason = "本根創新低＋本根爆量"
        else:
            reason = "本根創新低＋前一或前兩根量能位於今日前 12%"
        message = (
            f"📣 處置股量價監控：新低爆量訊號\n"
            f"股票：{state.symbol}\n"
            f"時間：{event_time.strftime('%Y-%m-%d %H:%M:%S')}\n"
            f"觸發方式：{reason}\n"
            f"1分K收盤：{bar.close:.2f}（最低 {bar.low:.2f}，前低 {prev_low:.2f}）\n"
            f"當日最高：{state.day_high:.2f}\n"
            f"距高點回檔：{drawdown:.2f}%\n"
            f"本分鐘量：{bar.volume:g}\n"
            f"前{BASELINE_BARS}根有成交1分K均量：{baseline:.1f}（{ratio:.2f}倍）\n"
            f"今日量能排名：第 {rank} / {n} 根（前 {rank / n * 100:.1f}%）\n"
            f"注意：這是觀察訊號，不代表已確認止跌。"
        )
        data_log(logging.WARNING,
                 f"{state.symbol} 新低爆量訊號已推播（內容含行情，log 省略）",
                 message.replace("\n", " | "))
        send_telegram_async(message)

        with (LOG_DIR / f"signals_{day_string()}.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps({
                "time": event_time.isoformat(), "symbol": state.symbol,
                "bar": {"open": bar.open, "high": bar.high, "low": bar.low,
                        "close": bar.close, "volume": bar.volume, "trades": bar.trades},
                "prev_low": prev_low, "day_high": state.day_high,
                "day_low": state.day_low,
                "drawdown_pct": drawdown, "baseline_volume": baseline,
                "volume_ratio": ratio, "rank": rank, "bars_today": n,
                "trigger_type": reason,
                "trigger_time": state.trigger_time.isoformat() if state.trigger_time else None,
                "trigger_price": state.trigger_price,
            }, ensure_ascii=False) + "\n")

    def flush_due_bars(self, now: datetime, force: bool = False) -> None:
        """分鐘結束（加寬限秒數）後結算 K 棒；force=True 時全部結算。"""
        for state in self.states.values():
            with state.lock:
                bar = state.current_bar
                if bar is None:
                    continue
                due = bar.minute + timedelta(minutes=1, seconds=FLUSH_GRACE_SECONDS)
                if force or now >= due:
                    self.close_current_bar(state)

    # ---------- 處理成交 ----------
    def process_trade(self, data: dict[str, Any]) -> None:
        symbol = str(data.get("symbol", "")).strip()
        if symbol not in self.states:
            return
        if data.get("isTrial") is True:
            return
        try:
            price = float(data.get("price") or 0)
            size = float(data.get("size") or 0)
            raw_time = int(data.get("time"))
        except (TypeError, ValueError):
            return
        if price <= 0 or size <= 0 or raw_time <= 0:
            return

        event_dt = datetime.fromtimestamp(raw_time / 1_000_000, TZ)  # epoch 微秒
        if event_dt.time() < MARKET_START or event_dt.time() > MARKET_END:
            return

        state = self.states[symbol]
        with state.lock:
            self.reset_if_new_day(state, event_dt)

            # 首次觸及跌停與首次打開各通知一次；後續反覆鎖住／打開均不再通知。
            limit_down = state.limit_down_price
            if limit_down is not None:
                if price <= limit_down and not state.limit_down_seen:
                    state.limit_down_seen = True
                    message = (
                        f"🔻 處置股量價監控：首次觸及跌停\n"
                        f"股票：{symbol}\n"
                        f"時間：{event_dt.strftime('%Y-%m-%d %H:%M:%S')}\n"
                        f"成交價：{price:.2f}（跌停價 {limit_down:.2f}）"
                    )
                    send_telegram_async(message)
                    data_log(logging.WARNING, f"{symbol} 首次觸及跌停已推播",
                             f"{symbol} 首次觸及跌停，成交價 {price:.2f}")
                elif (state.limit_down_seen and price > limit_down
                      and not state.limit_open_notified):
                    state.limit_open_notified = True
                    message = (
                        f"🔓 處置股量價監控：首次打開跌停\n"
                        f"股票：{symbol}\n"
                        f"時間：{event_dt.strftime('%Y-%m-%d %H:%M:%S')}\n"
                        f"最新成交價：{price:.2f}（跌停價 {limit_down:.2f}）"
                    )
                    send_telegram_async(message)
                    data_log(logging.WARNING, f"{symbol} 首次打開跌停已推播",
                             f"{symbol} 打開跌停，成交價 {price:.2f}")

            if price > state.day_high:
                state.day_high = price
            drawdown = (state.day_high - price) / state.day_high if state.day_high else 0.0
            if not state.armed and drawdown >= DRAWDOWN_TRIGGER:
                state.armed = True
                state.trigger_time = event_dt
                state.trigger_price = price
                data_log(
                    logging.WARNING,
                    f"{symbol} 啟動爆量監控",
                    f"{symbol} 啟動爆量監控：當日高點 {state.day_high:.2f}，"
                    f"最新成交 {price:.2f}，回檔 {drawdown * 100:.2f}%",
                )

            minute = event_dt.replace(second=0, microsecond=0)
            if state.last_finalized is not None and minute <= state.last_finalized:
                logger.debug("%s 收到已結算分鐘的遲到成交，略過", symbol)
                return

            bar = state.current_bar
            if bar is None:
                state.current_bar = MinuteBar(minute, price, price, price, price, size, 1)
            elif minute == bar.minute:
                bar.update(price, size)
            elif minute > bar.minute:
                self.close_current_bar(state)
                state.current_bar = MinuteBar(minute, price, price, price, price, size, 1)
            else:
                logger.debug("%s 收到較舊分鐘成交，略過", symbol)
                return

            if state.day_low <= 0 or price < state.day_low:
                state.day_low = price

            self.save_tick(state, event_dt, price, size)

    # ---------- 背景計時器 ----------
    def housekeeping(self) -> None:
        """每秒結算到期的 K 棒；過了收盤時間就結算全部並主動關閉連線。"""
        while not stop_requested:
            time.sleep(1)
            now = taipei_now()
            try:
                if now.time() > DISCONNECT_AFTER:
                    self.flush_due_bars(now, force=True)
                    app = self.ws_app
                    if app is not None and app.sock is not None and app.sock.connected:
                        logger.info("已過 %s，主動關閉連線", DISCONNECT_AFTER.strftime("%H:%M"))
                        app.close()
                else:
                    self.flush_due_bars(now)
            except Exception:
                logger.exception("housekeeping 例外")

    # ---------- WebSocket 事件 ----------
    def on_open(self, ws) -> None:
        logger.info("Fugle WebSocket 已連線，送出驗證")
        ws.send(json.dumps({"event": "auth", "data": {"apikey": self.api_key}}))

    def on_message(self, ws, message: str) -> None:
        try:
            payload = json.loads(message)
        except json.JSONDecodeError:
            logger.warning("收到無法解析的 WebSocket 訊息")
            return

        event = payload.get("event")
        if event == "authenticated":
            self.authenticated = True
            self.session_authenticated = True
            logger.info("驗證成功，開始訂閱 %d 檔股票", len(self.states))
            # 斷線太久：未完成的 K 棒可能漏成交，丟棄
            if self.disconnected_at and time.monotonic() - self.disconnected_at > STALE_GAP_SECONDS:
                for state in self.states.values():
                    with state.lock:
                        state.current_bar = None
                logger.warning("斷線超過 %d 秒，已丟棄未完成的 K 棒", STALE_GAP_SECONDS)
            self.disconnected_at = None
            for symbol in self.states:
                ws.send(json.dumps({
                    "event": "subscribe",
                    "data": {"channel": "trades", "symbol": symbol},
                }))
            self.connected_minute = taipei_now().replace(second=0, microsecond=0)
            self.backfill_today()
            return
        if event == "subscribed":
            logger.info("訂閱成功")
            today = taipei_now().date()
            if STARTUP_NOTIFY and self.startup_notified_day != today:
                self.startup_notified_day = today
                send_telegram_async(
                    f"✅ 量價監控已啟動，訂閱 {len(self.states)} 檔："
                    + "、".join(self.states)
                )
            return
        if event == "error":
            self.handle_error(ws, payload)
            return
        if event == "heartbeat" or event == "pong":
            return
        if event == "data" and payload.get("channel") == "trades":
            self.process_trade(payload.get("data", {}))

    def handle_error(self, ws, payload: dict[str, Any]) -> None:
        logger.error("Fugle WebSocket 回報錯誤：%s", payload)
        text = json.dumps(payload, ensure_ascii=False).lower()
        limit_words = ("limit", "exceed", "上限", "超過", "max")
        self.error_count += 1
        if not self.authenticated:
            self.fatal = "驗證階段收到錯誤，請確認 FUGLE_API_KEY：" + text[:200]
        elif any(w in text for w in limit_words):
            self.fatal = "訂閱數或連線數超過方案上限：" + text[:200]
        elif self.error_count >= MAX_ERRORS_PER_CONNECTION:
            self.fatal = f"同一連線連續收到 {self.error_count} 次錯誤：" + text[:200]
        if self.fatal:
            ws.close()

    def on_error(self, ws, error) -> None:
        logger.error("WebSocket 錯誤：%s", type(error).__name__)

    def on_close(self, ws, close_status_code, close_msg) -> None:
        logger.warning("WebSocket 已關閉：%s %s", close_status_code, close_msg)
        # 驗證前就被 4xxx 關閉，通常是金鑰或額度問題，重試沒有意義
        if (not self.authenticated and isinstance(close_status_code, int)
                and 4000 <= close_status_code < 5000 and not self.fatal):
            self.fatal = f"連線在驗證前被關閉（代碼 {close_status_code}）：{close_msg}"
        self.authenticated = False
        self.disconnected_at = time.monotonic()

    def run_connection(self) -> None:
        self.authenticated = False
        self.session_authenticated = False
        self.error_count = 0
        self.ws_app = websocket.WebSocketApp(
            WS_URL,
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
        )
        self.ws_app.run_forever(ping_interval=20, ping_timeout=10, reconnect=0)

    # ---------- 主迴圈 ----------
    def interruptible_sleep(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while not stop_requested and time.monotonic() < end:
            time.sleep(min(1.0, end - time.monotonic()))

    def run_forever(self) -> None:
        logger.info("監控標的：%s", ", ".join(self.states))
        logger.info(
            "參數：回檔 %.2f%%、爆量 %.2f 倍、基準前 %d 根有成交 1 分 K",
            DRAWDOWN_TRIGGER * 100, VOLUME_MULTIPLIER, BASELINE_BARS,
        )
        threading.Thread(target=self.housekeeping, daemon=True).start()

        backoff = BACKOFF_START
        while not stop_requested:
            now = taipei_now()
            if now.weekday() >= 5:
                if EXIT_AFTER_CLOSE:
                    logger.info("今天是週末，結束。")
                    return
                self.interruptible_sleep(60)
                continue
            if now.time() < CONNECT_START:
                self.interruptible_sleep(10)
                continue
            if now.time() > DISCONNECT_AFTER:
                if EXIT_AFTER_CLOSE:
                    self.flush_due_bars(now, force=True)
                    logger.info("已收盤，結束。")
                    return
                self.interruptible_sleep(60)
                continue

            logger.info("嘗試連線 Fugle WebSocket")
            started = time.monotonic()
            try:
                self.run_connection()
            except Exception as exc:
                logger.error("WebSocket 執行異常：%s", type(exc).__name__)

            if self.fatal:
                raise FatalError(self.fatal)
            if stop_requested or taipei_now().time() > DISCONNECT_AFTER:
                continue

            lived = time.monotonic() - started
            healthy = self.session_authenticated and lived >= HEALTHY_SESSION_SECONDS
            if healthy:
                backoff = BACKOFF_START          # 穩定運作過，重新計算
            logger.warning("%d 秒後重新連線", backoff)
            self.interruptible_sleep(backoff)
            if not healthy:
                backoff = min(backoff * 2, BACKOFF_MAX)


def request_stop(signum, frame):
    global stop_requested
    stop_requested = True
    logger.info("收到停止訊號，準備結束")


def main():
    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    monitor = None
    try:
        symbols = load_symbols()
        monitor = VolumeMonitor(symbols)
        monitor.run_forever()
    except FatalError as exc:
        logger.error("致命錯誤，停止重連：%s", exc)
        send_telegram(f"❌ 量價監控停止（不再重連）：{exc}")
        sys.exit(1)
    except Exception as exc:
        logger.exception("程式異常")
        send_telegram(f"❌ 量價監控程式異常：{type(exc).__name__}: {exc}")
        sys.exit(1)
    finally:
        if monitor is not None:
            monitor.flush_due_bars(taipei_now(), force=True)


if __name__ == "__main__":
    main()
