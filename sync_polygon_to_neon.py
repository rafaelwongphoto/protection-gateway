import os
import sys
import time
import argparse
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests
import numpy as np
import pandas as pd
import psycopg
from dotenv import load_dotenv

load_dotenv()

POLYGON_API_KEY = os.getenv("POLYGON_API_KEY")
NEON_DATABASE_URL = os.getenv("NEON_DATABASE_URL")
POLYGON_BASE = "https://api.polygon.io"
US_ET = ZoneInfo("America/New_York")


def today_et() -> date:
    """以美東時間 (America/New_York) 取得今日日期，避免 GitHub Actions UTC 時差導致抓錯明日日期。"""
    return datetime.now(US_ET).date()


# =============================================================================
# 1. 初始化與自動升級 Neon 資料表（DOUBLE PRECISION 避免極端合股還原價溢位）
# =============================================================================
def init_db(conn: psycopg.Connection):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS tickers (
                symbol VARCHAR(16) PRIMARY KEY,
                name TEXT,
                exchange VARCHAR(32),
                asset_type VARCHAR(32),
                updated_at TIMESTAMPTZ DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS daily_bars (
                trade_date DATE NOT NULL,
                symbol VARCHAR(16) NOT NULL,
                open DOUBLE PRECISION,
                high DOUBLE PRECISION,
                low DOUBLE PRECISION,
                close DOUBLE PRECISION NOT NULL,
                volume BIGINT NOT NULL,
                PRIMARY KEY (trade_date, symbol)
            );
            CREATE INDEX IF NOT EXISTS idx_daily_bars_symbol_date
                ON daily_bars (symbol, trade_date DESC);

            ALTER TABLE daily_bars
                ALTER COLUMN open TYPE DOUBLE PRECISION,
                ALTER COLUMN high TYPE DOUBLE PRECISION,
                ALTER COLUMN low TYPE DOUBLE PRECISION,
                ALTER COLUMN close TYPE DOUBLE PRECISION;

            CREATE TABLE IF NOT EXISTS gate1_breadth (
                trade_date DATE PRIMARY KEY,
                source VARCHAR(50) NOT NULL DEFAULT 'polygon_eod_cs',
                new_highs_52w INT NOT NULL,
                new_lows_52w INT NOT NULL,
                total_sample INT NOT NULL,
                mbg_ratio NUMERIC(6, 2) GENERATED ALWAYS AS (
                    ROUND(((new_highs_52w - new_lows_52w)::NUMERIC / NULLIF(total_sample, 0)) * 100, 2)
                ) STORED,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS gate2_rs_readings (
                trade_date DATE PRIMARY KEY,
                universe_count INT NOT NULL,
                top10_count INT NOT NULL,
                top10_median_1m NUMERIC(6, 2),
                all_median_1m NUMERIC(6, 2),
                spread_pp NUMERIC(6, 2) NOT NULL,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """)
    conn.commit()


# =============================================================================
# 共用 HTTP 請求（內建 429 速率限制與逾時自動重試）
# =============================================================================
def polygon_get(url: str, params: dict, max_retries: int = 5) -> dict:
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=45)
            if resp.status_code == 429:
                wait_sec = 15 * attempt
                print(f"  觸發 Polygon 速率限制 (429)，等待 {wait_sec} 秒後重試（第 {attempt}/{max_retries} 次）...")
                time.sleep(wait_sec)
                continue
            if resp.status_code == 403:
                # 免費版對尚未開放的當日 EOD 有時會回傳 403，改回空結果讓流程繼續處理其他日期
                print(f"  Polygon 回傳 403（該日期可能尚未開放免費 EOD 數據），略過此日。")
                return {"results": []}
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as e:
            if attempt == max_retries:
                raise
            wait_sec = 10 * attempt
            print(f"  請求異常 ({e})，等待 {wait_sec} 秒後重試（第 {attempt}/{max_retries} 次）...")
            time.sleep(wait_sec)
    raise RuntimeError("Polygon API 重試次數已達上限")


# =============================================================================
# 2. 同步全美股普通股 (Common Stock) 清單（排除 ETF、權證、優先股）
# =============================================================================
def sync_common_stocks(conn: psycopg.Connection, rate_limit_sleep: float = 0.0) -> set:
    print("正在從 Polygon.io 同步全美股普通股 (type=CS) 清單...")
    url = f"{POLYGON_BASE}/v3/reference/tickers"
    params = {
        "market": "stocks",
        "type": "CS",
        "active": "true",
        "limit": 1000,
        "apiKey": POLYGON_API_KEY,
    }

    rows = []
    while url:
        data = polygon_get(url, params)
        for item in data.get("results", []):
            sym = item.get("ticker")
            if sym and len(sym) <= 16:
                rows.append((
                    sym,
                    item.get("name", ""),
                    item.get("primary_exchange", ""),
                    item.get("type", "CS"),
                ))
        url = data.get("next_url")
        if url:
            params = {"apiKey": POLYGON_API_KEY}
            if rate_limit_sleep > 0:
                time.sleep(rate_limit_sleep)

    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE tickers;")
        with cur.copy("COPY tickers (symbol, name, exchange, asset_type) FROM STDIN") as copy:
            for r in rows:
                copy.write_row(r)
    conn.commit()

    cs_set = {r[0] for r in rows}
    print(f"已更新 {len(cs_set):,} 隻美股普通股至 Neon。")
    return cs_set


def get_cached_common_stocks(conn: psycopg.Connection) -> set:
    with conn.cursor() as cur:
        cur.execute("SELECT symbol FROM tickers WHERE asset_type = 'CS';")
        return {row[0] for row in cur.fetchall()}


def get_existing_bar_dates(conn: psycopg.Connection) -> set:
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT trade_date::TEXT FROM daily_bars;")
        return {row[0] for row in cur.fetchall()}


def get_existing_gate_dates(conn: psycopg.Connection) -> set:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT g1.trade_date::TEXT
            FROM gate1_breadth g1
            INNER JOIN gate2_rs_readings g2 ON g1.trade_date = g2.trade_date;
        """)
        return {row[0] for row in cur.fetchall()}


# =============================================================================
# 3. 抓取單日全市場 Grouped Daily Bars 並寫入 Neon
# =============================================================================
def fetch_and_store_grouped_daily(conn: psycopg.Connection, target_date: str, cs_symbols: set) -> int:
    url = f"{POLYGON_BASE}/v2/aggs/grouped/locale/us/market/stocks/{target_date}"
    params = {"adjusted": "true", "include_otc": "false", "apiKey": POLYGON_API_KEY}

    payload = polygon_get(url, params)
    results = payload.get("results", [])
    if not results:
        return 0

    rows = []
    for bar in results:
        sym = bar.get("T")
        if sym not in cs_symbols:
            continue
        c = bar.get("c")
        v = bar.get("v", 0)
        if c is None or c <= 0 or v is None:
            continue
        rows.append((
            target_date,
            sym,
            float(bar.get("o", c)),
            float(bar.get("h", c)),
            float(bar.get("l", c)),
            float(c),
            int(v),
        ))

    if not rows:
        return 0

    with conn.cursor() as cur:
        cur.execute("DELETE FROM daily_bars WHERE trade_date = %s;", (target_date,))
        with cur.copy(
            "COPY daily_bars (trade_date, symbol, open, high, low, close, volume) FROM STDIN"
        ) as copy:
            for r in rows:
                copy.write_row(r)
    conn.commit()
    return len(rows)


# =============================================================================
# 4. 清理超過 400 曆日的舊日線（維持 Neon 免費版容量在限額內）
# =============================================================================
def prune_old_bars(conn: psycopg.Connection, keep_calendar_days: int = 400):
    cutoff = (today_et() - timedelta(days=keep_calendar_days)).isoformat()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM daily_bars WHERE trade_date < %s;", (cutoff,))
    conn.commit()


# =============================================================================
# 5. 一次過計算第一道閘 (MBG Ratio) 與第二道閘 (RS Spread)
# =============================================================================
def calculate_and_save_gates(conn: psycopg.Connection, target_date: str):
    print(f"正在從 Neon 讀取近 260 個交易日數據以計算 {target_date} 雙閘...")

    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT trade_date
            FROM daily_bars
            WHERE trade_date <= %s
            ORDER BY trade_date DESC
            LIMIT 260;
        """, (target_date,))
        dates = [row[0] for row in cur.fetchall()]

    if not dates:
        print(f"找不到 {target_date} 或之前的交易日數據，跳過計算。")
        return

    latest_date = dates[0]
    oldest_date = dates[-1]
    if str(latest_date) != target_date:
        print(f"提示：{target_date} 非交易日或無數據，改為計算最新交易日 {latest_date}。")
        target_date = str(latest_date)

    query = """
        SELECT trade_date, symbol, high, low, close, volume
        FROM daily_bars
        WHERE trade_date BETWEEN %s AND %s
        ORDER BY trade_date ASC;
    """
    df = pd.read_sql(query, conn, params=(oldest_date, latest_date))
    df["close"] = df["close"].astype(float)
    df["high"] = df["high"].astype(float)
    df["low"] = df["low"].astype(float)
    df["volume"] = df["volume"].astype(float)
    df["dollar_vol"] = df["close"] * df["volume"]

    # 第一道閘：52 週新高 / 新低（全美股普通股，除 ETF）
    last_252_dates = sorted(dates)[:252] if len(dates) <= 252 else sorted(dates)[-252:]
    df_52w = df[df["trade_date"].isin(last_252_dates)]

    today_df = df_52w[df_52w["trade_date"] == latest_date].set_index("symbol")
    max_52w = df_52w.groupby("symbol")["high"].max()
    min_52w = df_52w.groupby("symbol")["low"].min()

    total_sample = len(today_df)
    new_highs = int((today_df["high"] >= max_52w.reindex(today_df.index)).sum())
    new_lows = int((today_df["low"] <= min_52w.reindex(today_df.index)).sum())
    mbg_ratio = round(((new_highs - new_lows) / total_sample) * 100, 2) if total_sample else 0.0

    print(f"[第一道閘] {target_date} | 新高: {new_highs} | 新低: {new_lows} | 樣本: {total_sample} | MBG: {mbg_ratio:.2f}%")

    # 第二道閘：強勢股相對表現
    close_piv = df.pivot(index="trade_date", columns="symbol", values="close").sort_index()
    dvol_piv = df.pivot(index="trade_date", columns="symbol", values="dollar_vol").sort_index()

    if len(close_piv) < 252:
        print(f"警告：資料庫目前僅有 {len(close_piv)} 個交易日（需滿 252 日才可計算第二道閘），僅寫入第一道閘。")
        g2_result = None
    else:
        valid_counts = close_piv.iloc[-252:].notna().sum()
        cond_age = valid_counts >= 250
        cond_price = close_piv.iloc[-1] >= 5.0
        cond_liq = dvol_piv.iloc[-50:].median() >= 5_000_000

        eligible_syms = close_piv.columns[cond_age & cond_price & cond_liq]
        sub_close = close_piv[eligible_syms]

        ret_1m = (sub_close.iloc[-1] / sub_close.iloc[-22] - 1.0) * 100.0
        ret_3m = (sub_close.iloc[-1] / sub_close.iloc[-64] - 1.0) * 100.0
        ret_6m = (sub_close.iloc[-1] / sub_close.iloc[-127] - 1.0) * 100.0
        ret_9m = (sub_close.iloc[-1] / sub_close.iloc[-190] - 1.0) * 100.0
        ret_12m = (sub_close.iloc[-1] / sub_close.iloc[-252] - 1.0) * 100.0

        rs_df = pd.DataFrame({
            "ret_1m": ret_1m,
            "rs_score": 0.40 * ret_3m + 0.20 * ret_6m + 0.20 * ret_9m + 0.20 * ret_12m
        }).dropna()

        universe_count = len(rs_df)
        cutoff_90 = rs_df["rs_score"].quantile(0.90)
        top10_df = rs_df[rs_df["rs_score"] >= cutoff_90]

        top10_count = len(top10_df)
        top10_med_1m = float(top10_df["ret_1m"].median())
        all_med_1m = float(rs_df["ret_1m"].median())
        spread_pp = round(top10_med_1m - all_med_1m, 2)

        g2_result = (
            target_date,
            universe_count,
            top10_count,
            round(top10_med_1m, 2),
            round(all_med_1m, 2),
            spread_pp,
        )
        print(
            f"[第二道閘] {target_date} | 股票池: {universe_count} | 前10%: {top10_count} | "
            f"Top10 1M: {top10_med_1m:.2f}% | 全部: {all_med_1m:.2f}% | Spread: {spread_pp:+.2f} pp"
        )

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO gate1_breadth (trade_date, source, new_highs_52w, new_lows_52w, total_sample)
            VALUES (%s, 'polygon_eod_cs', %s, %s, %s)
            ON CONFLICT (trade_date) DO UPDATE SET
                new_highs_52w = EXCLUDED.new_highs_52w,
                new_lows_52w = EXCLUDED.new_lows_52w,
                total_sample = EXCLUDED.total_sample;
        """, (target_date, new_highs, new_lows, total_sample))

        if g2_result:
            cur.execute("""
                INSERT INTO gate2_rs_readings
                    (trade_date, universe_count, top10_count, top10_median_1m, all_median_1m, spread_pp)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (trade_date) DO UPDATE SET
                    universe_count = EXCLUDED.universe_count,
                    top10_count = EXCLUDED.top10_count,
                    top10_median_1m = EXCLUDED.top10_median_1m,
                    all_median_1m = EXCLUDED.all_median_1m,
                    spread_pp = EXCLUDED.spread_pp;
            """, g2_result)
    conn.commit()
    print("雙閘數據已成功寫入 Neon Postgres。")


def main():
    if not POLYGON_API_KEY or not NEON_DATABASE_URL:
        raise RuntimeError("請先設定環境變數 POLYGON_API_KEY 與 NEON_DATABASE_URL")

    et_today_str = today_et().isoformat()

    parser = argparse.ArgumentParser(description="Polygon.io -> Neon 雙閘自動同步腳本（美東時區 + 自動補漏）")
    parser.add_argument("--date", type=str, default=et_today_str, help="指定美東日期 YYYY-MM-DD（預設美東今日）")
    parser.add_argument("--backfill-days", type=int, default=0, help="補齊過去 N 個曆日（首次建議 370）")
    parser.add_argument("--catchup-days", type=int, default=7, help="每日模式自動檢查並補齊過去 N 個曆日缺漏（預設 7）")
    parser.add_argument("--refresh-tickers", action="store_true", help="強制重新同步 Polygon 普通股清單")
    parser.add_argument("--sleep", type=float, default=12.5, help="每次 API 請求間隔秒數（Polygon 免費版預設 12.5）")
    args = parser.parse_args()

    with psycopg.connect(NEON_DATABASE_URL) as conn:
        init_db(conn)

        cs_symbols = get_cached_common_stocks(conn)
        if args.refresh_tickers or not cs_symbols:
            cs_symbols = sync_common_stocks(conn, rate_limit_sleep=args.sleep)

        end_dt = datetime.strptime(args.date, "%Y-%m-%d").date()

        if args.backfill_days > 0:
            existing_dates = get_existing_bar_dates(conn)
            start_dt = end_dt - timedelta(days=args.backfill_days)
            cur_dt = start_dt
            print(f"開始補齊 {start_dt} 至 {end_dt} 的日線數據（已存在 {len(existing_dates)} 個交易日將自動跳過）...")
            while cur_dt <= end_dt:
                if cur_dt.weekday() < 5:
                    d_str = cur_dt.isoformat()
                    if d_str in existing_dates:
                        print(f"  {d_str}: 已存在於 Neon，跳過")
                    else:
                        count = fetch_and_store_grouped_daily(conn, d_str, cs_symbols)
                        if count > 0:
                            print(f"  {d_str}: 已寫入 {count:,} 隻普通股")
                        if args.sleep > 0:
                            time.sleep(args.sleep)
                cur_dt += timedelta(days=1)
            calculate_and_save_gates(conn, args.date)
        else:
            # 每日自動同步 + 自動檢查近 7 日缺漏（徹底解決 UTC 時差、假期或 Polygon EOD 延遲問題）
            existing_bar_dates = get_existing_bar_dates(conn)
            existing_gate_dates = get_existing_gate_dates(conn)
            start_dt = end_dt - timedelta(days=args.catchup_days)
            cur_dt = start_dt
            dates_to_calc = []
            api_calls = 0

            print(f"美東今日：{et_today_str}｜自動檢查並補齊 {start_dt} 至 {end_dt} 的交易日數據...")
            while cur_dt <= end_dt:
                if cur_dt.weekday() < 5:
                    d_str = cur_dt.isoformat()
                    if d_str not in existing_bar_dates:
                        if api_calls > 0 and args.sleep > 0:
                            time.sleep(args.sleep)
                        count = fetch_and_store_grouped_daily(conn, d_str, cs_symbols)
                        api_calls += 1
                        if count > 0:
                            print(f"  {d_str}: 已寫入 {count:,} 隻普通股日線")
                            existing_bar_dates.add(d_str)
                            dates_to_calc.append(d_str)
                        else:
                            print(f"  {d_str}: 無交易數據（美股假期或尚未開放免費 EOD）")
                    elif d_str not in existing_gate_dates:
                        # 日線已在 Neon，但雙閘尚未計算過
                        dates_to_calc.append(d_str)
                cur_dt += timedelta(days=1)

            if not dates_to_calc:
                print("近 7 日所有已開放交易日均已是最新狀態。")
            else:
                for d_str in sorted(set(dates_to_calc)):
                    calculate_and_save_gates(conn, d_str)

            prune_old_bars(conn, keep_calendar_days=400)


if __name__ == "__main__":
    main()
