# -*- coding: utf-8 -*-
"""
處置股盤前排行榜＋盤中監控＋手機推播
版本：0.3

流程：
1. 盤前抓取 TWSE 上市、TPEx 上櫃處置股名單（只保留四碼普通股）。
2. 依「處置開始日前 20 個交易日平均成交金額」排序（Fugle 歷史日 K turnover）。
3. 取前 MAX_MONITORED 名：奇數名次由帳號 A 輪詢、偶數名次由帳號 B 輪詢。
4. 盤中每 POLL_INTERVAL_SECONDS 秒輪完一輪，請求平均分散，不會同時送出。
5. 某帳號連續失敗或金鑰失效時，它負責的股票自動改由另一帳號接手。
6. 有訊號就透過 Telegram 推播到手機；同一檔同一種訊號每天只推一次。

金鑰與推播設定一律從環境變數讀取（GitHub Actions 用 Secrets），不要寫進程式碼：
  FUGLE_API_KEY_A、TELEGRAM_BOT_TOKEN、TELEGRAM_CHAT_ID

依富果使用規範，每人限用一個帳號、不得借用他人帳號規避免費額度，
所以本程式只用一把金鑰。20 檔 × 每 30 秒 = 每分鐘 40 次，在免費額度內。
公開 repo 的 Actions log 任何人都看得到，QUIET_PUBLIC_LOG=True 時不在 log 印出行情資料。

訊號：布林位階（上軌 +10、中軌 0、下軌 -10）由上往下跌破 POSITION_ALERT 時警示。
位階用日線布林通道計算：前 19 日收盤價＋盤中最新成交價。
Fugle quote 回應欄位（lastPrice、closePrice、lastUpdated）請先實際印出一次確認。
"""

import csv
import os
import re
import statistics
import sys
import time
from datetime import date, datetime, timedelta, time as dtime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests


# ======================== 使用者設定 ========================

API_KEY_A = os.getenv("FUGLE_API_KEY_A", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

MAX_MONITORED = 20              # 監控前幾名
POLL_INTERVAL_SECONDS = 30      # 每檔多久查一次
INTRADAY_LIMIT_PER_MINUTE = 60  # 免費方案日內行情額度（每帳號）
RESERVE_PER_MINUTE = 10         # 保留額度
KEY_FAIL_THRESHOLD = 5          # 連續失敗幾次視為帳號失效
BACKOFF_429_SECONDS = 15        # 收到 429 後暫停秒數

AVERAGE_TRADING_DAYS = 20
CALENDAR_LOOKBACK_DAYS = 60
HISTORICAL_INTERVAL_SECONDS = 1.1   # 單一帳號：約 55 次/分鐘，低於歷史行情 60 次/分鐘上限
REQUEST_TIMEOUT_SECONDS = 15
LIST_FETCH_TIMEOUT_SECONDS = 30   # 交易所網站較慢，名單抓取給較長逾時
LIST_FETCH_ATTEMPTS = 5           # 失敗重試次數（間隔 15、30、45、60 秒）

MARKET_OPEN = dtime(9, 0)
MARKET_CLOSE = dtime(13, 35)

# 布林位階策略：上軌 = +10、中軌 = 0、下軌 = -10
BB_PERIOD = 20           # 布林通道天數（日線）
BB_K = 2.0               # 標準差倍數
POSITION_ALERT = 5.0     # 位階由上往下跌到此值或以下即警示
QUIET_PUBLIC_LOG = True     # 公開 repo 請保持 True：log 不印價格、成交值、位階等行情資料
PUSH_MORNING_LIST = True    # 盤前推播今日處置名單（確認程式有在跑）
PUSH_DAILY_SUMMARY = False  # 收盤「監控結束」訊息是否推播
REARM_GAP = 1.0          # 警示後須回到 POSITION_ALERT + REARM_GAP 以上才會再次警示

TZ = ZoneInfo("Asia/Taipei")
OUTPUT_DIR = Path("reports")
BASE_FUGLE = "https://api.fugle.tw/marketdata/v1.0/stock"
TWSE_DISPOSAL_URL = "https://www.twse.com.tw/rwd/zh/announcement/punish?response=json"
TPEX_DISPOSAL_URL = (
    "https://www.tpex.org.tw/web/bulletin/disposal_information/"
    "disposal_information_result.php?l=zh-tw&o=json"
)
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 Chrome/120 Safari/537.36"
}


# ======================== 時間與推播 ========================

def now_tw():
    return datetime.now(TZ)


def today_tw():
    return now_tw().date()


def notify(text, push=True, data=False):
    """推播到 Telegram 並寫 log；push=False 只寫 log。
    data=True 表示內容含行情資料，QUIET_PUBLIC_LOG 時 log 只記一行摘要。"""
    shown = "（含行情資料，log 省略）" if data and QUIET_PUBLIC_LOG else text
    print(f"[{now_tw():%H:%M:%S}] {shown}")
    if not push or not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            data={"chat_id": TELEGRAM_CHAT_ID, "text": text},
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        print(f"  Telegram 推播失敗：{exc}")


# ======================== 處置股名單 ========================

def roc_to_iso(value):
    """將 115/12/10、115年12月10日、2026-12-10 等轉成 YYYY-MM-DD。"""
    s = str(value or "").strip()
    s = s.replace("年", "/").replace("月", "/").replace("日", "")
    s = s.replace("-", "/").replace(".", "/")
    m = re.search(r"(\d{2,4})\s*/\s*(\d{1,2})\s*/\s*(\d{1,2})", s)
    if not m:
        return ""
    y, mo, d = map(int, m.groups())
    if y < 1911:
        y += 1911
    try:
        return date(y, mo, d).isoformat()
    except ValueError:
        return ""


def clean_name(raw):
    """移除官方資料夾帶的連結：HTML 標籤、[名稱](網址)、(../../路徑.html?...)。"""
    s = str(raw or "")
    s = re.sub(r"<[^>]+>", "", s)
    s = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", s)
    s = re.sub(r"\([^)]*(?:/|\.html|\?)[^)]*\)", "", s)
    return s.replace("[", "").replace("]", "").strip()


def first_value(row, candidates):
    normalized = {re.sub(r"[\s_\-]", "", str(k)).lower(): v for k, v in row.items()}
    for c in candidates:
        key = re.sub(r"[\s_\-]", "", c).lower()
        if key in normalized:
            return normalized[key]
    return ""


def flatten_disposal_payload(payload, market):
    """將交易所回傳內容轉成統一欄位；格式無法辨識時回傳空清單，由主流程中止。"""
    records = []

    def add_dict(row):
        code = str(first_value(row, [
            "證券代號", "有價證券代號", "股票代號", "代號",
            "SecuritiesCompanyCode", "Code", "StockNo", "股票代碼"])).strip()
        if not re.fullmatch(r"\d{4,6}[A-Z]?", code):
            return
        name = first_value(row, ["證券名稱", "有價證券名稱", "股票名稱", "名稱",
                                 "CompanyName", "Name"])
        start = first_value(row, ["處置起迄時間", "處置起訖時間", "處置期間", "處置開始日期",
                                  "處置起日", "開始日期", "StartDate", "處置日期"])
        end = first_value(row, ["處置結束日期", "處置迄日", "結束日期", "EndDate"])
        reason = first_value(row, ["處置條件", "處置原因", "處置措施", "處置內容", "Reason"])
        if not end and start:
            dates = re.findall(r"\d{2,4}[年/.-]\d{1,2}[月/.-]\d{1,2}日?", str(start))
            if len(dates) >= 2:
                start, end = dates[0], dates[1]
        records.append({
            "market": market, "code": code, "name": clean_name(name),
            "start": roc_to_iso(start), "end": roc_to_iso(end),
            "reason": str(reason).strip(),
        })

    def walk(obj):
        if isinstance(obj, dict):
            if any(k in obj for k in ("證券代號", "有價證券代號", "股票代號",
                                      "SecuritiesCompanyCode", "Code")):
                add_dict(obj)
                return
            fields = obj.get("fields") or obj.get("欄位") or obj.get("columns")
            data = obj.get("data") or obj.get("aaData") or obj.get("資料")
            if isinstance(fields, list) and isinstance(data, list):
                for item in data:
                    if isinstance(item, list):
                        add_dict(dict(zip(fields, item)))
                    elif isinstance(item, dict):
                        add_dict(item)
                return
            for key in ("tables", "result", "data", "aaData", "records"):
                if key in obj:
                    walk(obj[key])
        elif isinstance(obj, list):
            for item in obj:
                if isinstance(item, dict):
                    walk(item)

    walk(payload)
    return records


def fetch_market_list(market, url):
    """抓單一市場名單；逾時或連線錯誤會重試，間隔逐次拉長。"""
    last_exc = None
    for attempt in range(1, LIST_FETCH_ATTEMPTS + 1):
        try:
            r = requests.get(url, headers=HEADERS, timeout=LIST_FETCH_TIMEOUT_SECONDS)
            r.raise_for_status()
            rows = flatten_disposal_payload(r.json(), market)
            if not rows:
                # 格式無法辨識不是網路問題，重試也沒用
                raise ValueError(f"{market}名單回應成功，但無法辨識資料欄位。")
            print(f"✓ {market}處置股公告：{len(rows)} 筆（第 {attempt} 次嘗試）")
            return rows
        except ValueError:
            raise
        except Exception as exc:
            last_exc = exc
            print(f"  {market}名單第 {attempt} 次失敗：{exc}")
            if attempt < LIST_FETCH_ATTEMPTS:
                time.sleep(15 * attempt)
    raise RuntimeError(f"{market}名單重試 {LIST_FETCH_ATTEMPTS} 次仍失敗：{last_exc}")


def fetch_disposal_list(today):
    all_rows, errors = [], []
    for market, url in (("上市", TWSE_DISPOSAL_URL), ("上櫃", TPEX_DISPOSAL_URL)):
        try:
            all_rows.extend(fetch_market_list(market, url))
        except Exception as exc:
            errors.append(str(exc))
    if len(errors) == 2:
        raise RuntimeError("上市、上櫃處置股名單都取得失敗，今日無法監控。\n"
                           + "\n".join(" - " + e for e in errors))
    if errors:
        # 只缺一邊時照常監控取得的那一邊，並明確警告，避免誤以為完整
        notify("⚠️ 處置股名單不完整，今日只監控取得的市場：\n"
               + "\n".join(" - " + e for e in errors))

    # 只保留今天仍在處置期間、且為四碼普通股者；同代碼保留開始日最晚的一筆
    by_code = {}
    for row in all_rows:
        if not re.fullmatch(r"\d{4}", row["code"]):
            continue
        try:
            start = date.fromisoformat(row["start"]) if row["start"] else None
            end = date.fromisoformat(row["end"]) if row["end"] else None
        except ValueError:
            continue
        if not start or start > today or (end and today > end):
            continue
        old = by_code.get(row["code"])
        if old is None or row["start"] > old["start"]:
            by_code[row["code"]] = row
    return list(by_code.values())


# ======================== Fugle API 帳號 ========================

class RateLimited(Exception):
    pass


class ApiKey:
    def __init__(self, label, key):
        self.label = label
        self.key = key
        self.fail = 0
        self.dead = False
        self.cooldown_until = 0.0

    def usable(self):
        return not self.dead and time.monotonic() >= self.cooldown_until

    def get(self, path, params=None):
        r = requests.get(
            f"{BASE_FUGLE}/{path}",
            headers={"X-API-KEY": self.key, **HEADERS},
            params=params, timeout=REQUEST_TIMEOUT_SECONDS,
        )
        if r.status_code == 429:
            self.cooldown_until = time.monotonic() + BACKOFF_429_SECONDS
            raise RateLimited(f"帳號 {self.label} 收到 429，暫停 {BACKOFF_429_SECONDS} 秒")
        if r.status_code in (401, 403):
            self.mark_dead(f"金鑰無效或無權限（HTTP {r.status_code}）")
            raise RuntimeError(f"帳號 {self.label} 金鑰失效")
        r.raise_for_status()
        self.fail = 0
        return r.json()

    def record_failure(self, exc):
        self.fail += 1
        if self.fail >= KEY_FAIL_THRESHOLD:
            self.mark_dead(f"連續失敗 {self.fail} 次：{exc}")

    def mark_dead(self, reason):
        if not self.dead:
            self.dead = True
            notify(f"⚠️ 帳號 {self.label} 停用：{reason}。若無其他帳號，今日監控將中止。")


def pick_key(stock, keys):
    """優先用指定帳號；不能用時改用另一個帳號（故障轉移）。"""
    primary = keys[stock["assigned"]]
    if primary.usable():
        return primary
    if not primary.dead:          # 只是 429 冷卻中，這一輪先跳過
        return None
    for k in keys:
        if k is not primary and k.usable():
            return k
    return None


# ======================== 盤前排行 ========================

def pick_alive(keys, i):
    alive = [k for k in keys if not k.dead] or keys
    return alive[i % len(alive)]


def fetch_average_turnover(stock, api):
    """處置開始日前 20 個交易日平均成交金額（萬元）。"""
    end_day = date.fromisoformat(stock["start"]) - timedelta(days=1)
    payload = api.get(f"historical/candles/{stock['code']}", {
        "from": (end_day - timedelta(days=CALENDAR_LOOKBACK_DAYS)).isoformat(),
        "to": end_day.isoformat(),
        "timeframe": "D", "fields": "turnover", "sort": "desc",
    })
    turnovers = []
    for c in payload.get("data", []):
        try:
            turnovers.append(float(c.get("turnover")) / 10000.0)
        except (TypeError, ValueError):
            continue
    turnovers = turnovers[:AVERAGE_TRADING_DAYS]
    if len(turnovers) < AVERAGE_TRADING_DAYS:
        raise RuntimeError(f"只有 {len(turnovers)} 個交易日資料")
    return statistics.mean(turnovers)


def build_ranking(stocks, keys):
    print("\n取得處置前歷史成交金額……")
    ok, failed = [], []
    for i, stock in enumerate(stocks):
        api = pick_alive(keys, i)
        try:
            stock["avg_turnover_wan"] = round(fetch_average_turnover(stock, api), 1)
            ok.append(stock)
            if not QUIET_PUBLIC_LOG:
                print(f"  {stock['code']} {stock['name']}：{stock['avg_turnover_wan']:,.1f} 萬元")
        except Exception as exc:
            stock["avg_turnover_wan"] = None
            stock["error"] = str(exc)
            failed.append(stock)
            print(f"  {stock['code']} {stock['name']}：失敗（{exc}）")
        time.sleep(HISTORICAL_INTERVAL_SECONDS)

    ok.sort(key=lambda s: s["avg_turnover_wan"], reverse=True)
    ranked = ok + failed   # 歷史資料失敗的股票排在後面，名額夠仍會監控
    for rank, s in enumerate(ranked, 1):
        s["rank"] = rank
        if rank <= MAX_MONITORED:
            s["assigned"] = (rank - 1) % len(keys)
            s["assigned_api"] = keys[s["assigned"]].label
        else:
            s["assigned_api"] = "未監控"
    return ranked, ranked[:MAX_MONITORED]


def fetch_recent_closes(stock, api, today):
    """抓今天以前最近 BB_PERIOD 個交易日收盤價（新到舊）。"""
    end_day = today - timedelta(days=1)
    payload = api.get(f"historical/candles/{stock['code']}", {
        "from": (end_day - timedelta(days=CALENDAR_LOOKBACK_DAYS)).isoformat(),
        "to": end_day.isoformat(),
        "timeframe": "D", "fields": "close", "sort": "desc",
    })
    closes = []
    for c in payload.get("data", []):
        try:
            closes.append(float(c.get("close")))
        except (TypeError, ValueError):
            continue
    closes = closes[:BB_PERIOD]
    if len(closes) < BB_PERIOD:
        raise RuntimeError(f"收盤價只有 {len(closes)} 日，不足 {BB_PERIOD} 日")
    return closes


def bollinger_position(price, prior_closes):
    """位階 = 10 ×（價格 − 中軌）÷（上軌 − 中軌）。
    prior_closes 為前 BB_PERIOD-1 日收盤價；可超出 ±10。"""
    window = list(prior_closes[:BB_PERIOD - 1]) + [price]
    mid = statistics.mean(window)
    band = BB_K * statistics.pstdev(window)
    if band == 0:
        return 0.0
    return 10.0 * (price - mid) / band


def prepare_positions(monitored, keys, today):
    """盤前為每檔準備收盤價，並算出昨日收盤位階作為起始狀態。"""
    print("\n取得布林通道所需收盤價……")
    for i, s in enumerate(monitored):
        api = pick_alive(keys, i)
        try:
            closes = fetch_recent_closes(s, api, today)
            s["prior_closes"] = closes[:BB_PERIOD - 1]
            s["yesterday_position"] = bollinger_position(closes[0], closes[1:])
            if not QUIET_PUBLIC_LOG:
                print(f"  {s['code']} {s['name']}：昨日位階 {s['yesterday_position']:+.1f}")
        except Exception as exc:
            s["prior_closes"] = None
            s["yesterday_position"] = None
            print(f"  {s['code']} {s['name']}：無法計算位階（{exc}），盤中不判斷訊號")
        time.sleep(HISTORICAL_INTERVAL_SECONDS)


def check_capacity(n_stocks):
    budget = INTRADAY_LIMIT_PER_MINUTE - RESERVE_PER_MINUTE
    worst = n_stocks * 60 / POLL_INTERVAL_SECONDS   # 單一帳號接手全部時
    if worst > budget:
        print(f"注意：若只剩一個帳號，需 {worst:.0f} 次/分鐘，超過可用 {budget} 次。")


def save_csv(ranked, today):
    OUTPUT_DIR.mkdir(exist_ok=True)
    path = OUTPUT_DIR / f"{today.isoformat()}_處置股排行榜.csv"
    cols = ["rank", "code", "name", "market", "avg_turnover_wan",
            "start", "end", "assigned_api", "reason", "error"]
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(ranked)
    return path


# ======================== 盤中監控 ========================

def check_signals(stock, q, st):
    """位階由上往下跌破 POSITION_ALERT 時回傳警示文字，否則回傳 None。
    st["armed"] 為 True 代表目前在門檻之上、可以觸發；觸發後須回升到
    POSITION_ALERT + REARM_GAP 以上才重新武裝，避免在門檻附近反覆推播。"""
    if not stock.get("prior_closes"):
        return None
    price = q.get("lastPrice") or q.get("closePrice")
    if price is None:
        return None
    pos = bollinger_position(float(price), stock["prior_closes"])
    st["position"] = pos

    if st["armed"] is None:           # 昨日位階無法計算時，以第一筆報價決定起始狀態
        st["armed"] = pos > POSITION_ALERT
        return None
    if st["armed"] and pos <= POSITION_ALERT:
        st["armed"] = False
        prev = st["last_position"]
        prev_text = f"{prev:+.1f}" if prev is not None else "昨收"
        return (f"⚠️ #{stock['rank']} {stock['code']} {stock['name']} 位階跌破 "
                f"{POSITION_ALERT:g}：{prev_text} → {pos:+.1f}，價 {price}")
    if not st["armed"] and pos >= POSITION_ALERT + REARM_GAP:
        st["armed"] = True
    return None


def poll_one(stock, api, st):
    try:
        q = api.get(f"intraday/quote/{stock['code']}")
    except RateLimited as exc:
        print(f"  {exc}")
        return
    except Exception as exc:
        print(f"  {stock['code']} 帳號 {api.label} 查詢失敗：{exc}")
        api.record_failure(exc)
        return

    updated = q.get("lastUpdated")
    if updated is not None and updated == st["last_updated"]:
        return   # 尚未有新撮合
    st["last_updated"] = updated
    text = check_signals(stock, q, st)
    if text:
        notify(text, data=True)
    if st.get("position") is not None:
        st["last_position"] = st["position"]


def wait_until(t):
    target = datetime.combine(today_tw(), t, TZ)
    seconds = (target - now_tw()).total_seconds()
    if seconds > 0:
        print(f"等待到 {t:%H:%M}（約 {seconds / 60:.0f} 分鐘）……")
        time.sleep(seconds)


def monitor(stocks, keys):
    state = {}
    for s in stocks:
        y = s.get("yesterday_position")
        state[s["code"]] = {
            "last_updated": None,
            "position": None,
            "last_position": y,
            # 昨收在門檻之上 → 今天一開盤就跳空跌破也會警示（急跌）
            "armed": (y > POSITION_ALERT) if y is not None else None,
        }
    step = POLL_INTERVAL_SECONDS / len(stocks)   # 請求平均分散在一輪內
    next_t = time.monotonic()
    i = 0
    while now_tw().time() < MARKET_CLOSE:
        if all(k.dead for k in keys):
            notify("❌ API 帳號已停用，今日監控中止。")
            return
        stock = stocks[i % len(stocks)]
        i += 1
        api = pick_key(stock, keys)
        if api:
            poll_one(stock, api, state[stock["code"]])
        next_t += step
        delay = next_t - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        else:
            next_t = time.monotonic()


# ======================== 主流程 ========================

def main():
    today = today_tw()
    if today.weekday() >= 5:
        print("今天是週末，不執行。")
        return
    if not API_KEY_A:
        raise RuntimeError("請設定環境變數 FUGLE_API_KEY_A。")

    keys = [ApiKey("A", API_KEY_A)]
    stocks = fetch_disposal_list(today)
    if not stocks:
        notify(f"{today} 官方來源沒有處置期間中的股票（或今日休市），不監控。", push=PUSH_MORNING_LIST)
        return

    ranked, monitored = build_ranking(stocks, keys)
    path = save_csv(ranked, today)
    print(f"報表已輸出：{path.resolve()}")
    check_capacity(len(monitored))
    prepare_positions(monitored, keys, today)

    lines = [f"📋 {today} 處置股 {len(ranked)} 檔，監控前 {len(monitored)} 名"
             f"（位階跌破 {POSITION_ALERT:g} 警示）："]
    for s in monitored:
        avg = f"{s['avg_turnover_wan']:,.0f}萬" if s["avg_turnover_wan"] else "無資料"
        y = s.get("yesterday_position")
        pos = f"昨位階 {y:+.1f}" if y is not None else "位階無資料"
        lines.append(f"{s['rank']}. {s['code']} {s['name']}｜{avg}｜{pos}｜{s['assigned_api']}")
    notify("\n".join(lines), push=PUSH_MORNING_LIST, data=True)

    if now_tw().time() >= MARKET_CLOSE:
        print("已過收盤時間，今日不進行盤中監控。")
        return
    wait_until(MARKET_OPEN)
    monitor(monitored, keys)
    notify(f"✅ {today} 盤中監控結束。", push=PUSH_DAILY_SUMMARY)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n使用者中止程式。")
    except Exception as exc:
        notify(f"❌ 程式停止：{exc}")
        sys.exit(1)
    finally:
        if sys.stdin and sys.stdin.isatty():
            input("\n按 Enter 結束……")
