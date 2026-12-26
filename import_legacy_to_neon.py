import os
import re
import json
import argparse
from pathlib import Path
from typing import List, Dict, Tuple

import psycopg
from dotenv import load_dotenv

load_dotenv()


def parse_from_dashboard_json(json_path: Path) -> Tuple[List[Dict], List[Dict]]:
    obj = json.loads(json_path.read_text(encoding="utf-8"))
    g1_rows = [
        {
            "trade_date": str(r["date"])[:10],
            "source": r.get("source", "Barchart收市(除ETF)"),
            "new_highs_52w": int(r["new_highs_52w"]),
            "new_lows_52w": int(r["new_lows_52w"]),
            "total_sample": int(r["total_sample"]),
        }
        for r in obj.get("gate1", [])
    ]
    g2_rows = [
        {
            "trade_date": str(r["date"])[:10],
            "universe_count": int(r.get("universe_count") or 0),
            "top10_count": int(r.get("top10_count") or 0),
            "spread_pp": round(float(r["spread_pp"]), 2),
        }
        for r in obj.get("gate2", [])
    ]
    g1_rows.sort(key=lambda r: r["trade_date"])
    g2_rows.sort(key=lambda r: r["trade_date"])
    return g1_rows, g2_rows


def parse_from_legacy_html(html_path: Path) -> Tuple[List[Dict], List[Dict]]:
    html_text = html_path.read_text(encoding="utf-8")
    m1 = re.search(r"const\s+DEFAULT_HISTORY\s*=\s*\[(.*?)\];", html_text, flags=re.DOTALL)
    m2 = re.search(r"const\s+G2_LIVE_READINGS\s*=\s*(\[.*?\]);", html_text, flags=re.DOTALL)
    if not m1 or not m2:
        raise ValueError("在 HTML 中找不到 DEFAULT_HISTORY 或 G2_LIVE_READINGS")

    row_pattern = re.compile(
        r"\{[^\}]*?date:\s*'(?P<date>\d{4}-\d{2}-\d{2})'[^\}]*?"
        r"mode:\s*'(?P<mode>[^']+)'[^\}]*?"
        r"newHighs:\s*(?P<highs>\d+)[^\}]*?"
        r"newLows:\s*(?P<lows>\d+)[^\}]*?"
        r"totalSample:\s*(?P<sample>\d+)[^\}]*?\}",
        flags=re.DOTALL,
    )
    g1_rows = [
        {
            "trade_date": m.group("date"),
            "source": m.group("mode"),
            "new_highs_52w": int(m.group("highs")),
            "new_lows_52w": int(m.group("lows")),
            "total_sample": int(m.group("sample")),
        }
        for m in row_pattern.finditer(m1.group(1))
    ]
    g2_rows = [
        {
            "trade_date": str(item["date"])[:10],
            "universe_count": int(item.get("universe_count") or 0),
            "top10_count": int(item.get("top10_count") or 0),
            "spread_pp": round(float(item["spread_pp"]), 2),
        }
        for item in json.loads(m2.group(1))
        if item.get("date") and item.get("spread_pp") is not None
    ]
    g1_rows.sort(key=lambda r: r["trade_date"])
    g2_rows.sort(key=lambda r: r["trade_date"])
    return g1_rows, g2_rows


def ensure_schema(conn: psycopg.Connection):
    with conn.cursor() as cur:
        cur.execute("""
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

            CREATE OR REPLACE VIEW v_dual_gate_dashboard AS
            WITH g1_calc AS (
                SELECT
                    trade_date,
                    source,
                    new_highs_52w,
                    new_lows_52w,
                    total_sample,
                    mbg_ratio,
                    ROUND(AVG(mbg_ratio) OVER (ORDER BY trade_date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW), 2) AS mbg_5d_ma,
                    LAG(mbg_ratio) OVER (ORDER BY trade_date) AS prev_mbg_ratio
                FROM gate1_breadth
            ),
            g2_calc AS (
                SELECT
                    trade_date,
                    universe_count,
                    top10_count,
                    spread_pp,
                    ROUND((
                        (SELECT COUNT(*)::NUMERIC
                         FROM gate2_rs_readings g2_sub
                         WHERE g2_sub.trade_date <= g2.trade_date
                           AND g2_sub.trade_date > g2.trade_date - INTERVAL '3 years'
                           AND g2_sub.spread_pp <= g2.spread_pp)
                        / NULLIF((
                         SELECT COUNT(*)::NUMERIC
                         FROM gate2_rs_readings g2_sub
                         WHERE g2_sub.trade_date <= g2.trade_date
                           AND g2_sub.trade_date > g2.trade_date - INTERVAL '3 years'
                        ), 0)
                    ) * 100, 1) AS percentile_3y,
                    ROUND((
                        SELECT PERCENTILE_CONT(0.05) WITHIN GROUP (ORDER BY g2_sub.spread_pp)
                        FROM gate2_rs_readings g2_sub
                        WHERE g2_sub.trade_date <= g2.trade_date
                          AND g2_sub.trade_date > g2.trade_date - INTERVAL '3 years'
                    )::NUMERIC, 2) AS rolling_3y_p05_pp
                FROM gate2_rs_readings g2
            )
            SELECT
                COALESCE(g1.trade_date, g2.trade_date) AS trade_date,
                g1.source AS gate1_source,
                g1.new_highs_52w,
                g1.new_lows_52w,
                g1.total_sample,
                g1.mbg_ratio,
                g1.mbg_5d_ma,
                CASE
                    WHEN g1.mbg_ratio IS NULL THEN '待更新'
                    WHEN g1.mbg_ratio < -9 THEN '極弱'
                    WHEN g1.mbg_ratio <= -2 AND g1.prev_mbg_ratio <= -2 THEN '警戒'
                    WHEN g1.mbg_ratio <= -2 THEN '單日轉弱'
                    ELSE '正常'
                END AS gate1_status,
                g2.universe_count,
                g2.top10_count,
                g2.spread_pp,
                g2.rolling_3y_p05_pp,
                g2.percentile_3y,
                CASE
                    WHEN g2.spread_pp IS NULL THEN '待更新'
                    WHEN g2.spread_pp <= g2.rolling_3y_p05_pp THEN '落閘'
                    WHEN g2.percentile_3y <= 15 THEN '警戒'
                    ELSE '開閘'
                END AS gate2_status
            FROM g1_calc g1
            FULL OUTER JOIN g2_calc g2 ON g1.trade_date = g2.trade_date
            ORDER BY trade_date DESC;
        """)
    conn.commit()


def import_to_neon(database_url: str, g1_rows: List[Dict], g2_rows: List[Dict], overwrite: bool = False):
    with psycopg.connect(database_url) as conn:
        ensure_schema(conn)

        g1_conflict = (
            "DO UPDATE SET source = EXCLUDED.source, new_highs_52w = EXCLUDED.new_highs_52w, "
            "new_lows_52w = EXCLUDED.new_lows_52w, total_sample = EXCLUDED.total_sample"
            if overwrite else "DO NOTHING"
        )
        g2_conflict = (
            "DO UPDATE SET universe_count = EXCLUDED.universe_count, "
            "top10_count = EXCLUDED.top10_count, spread_pp = EXCLUDED.spread_pp"
            if overwrite else "DO NOTHING"
        )

        with conn.cursor() as cur:
            cur.executemany(
                f"""
                INSERT INTO gate1_breadth (trade_date, source, new_highs_52w, new_lows_52w, total_sample)
                VALUES (%(trade_date)s, %(source)s, %(new_highs_52w)s, %(new_lows_52w)s, %(total_sample)s)
                ON CONFLICT (trade_date) {g1_conflict};
                """,
                g1_rows,
            )
            cur.executemany(
                f"""
                INSERT INTO gate2_rs_readings (trade_date, universe_count, top10_count, spread_pp)
                VALUES (%(trade_date)s, %(universe_count)s, %(top10_count)s, %(spread_pp)s)
                ON CONFLICT (trade_date) {g2_conflict};
                """,
                g2_rows,
            )
            cur.execute("SELECT COUNT(*) FROM gate1_breadth;")
            g1_total = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM gate2_rs_readings;")
            g2_total = cur.fetchone()[0]
        conn.commit()
    print(f"匯入完成！Neon 目前共有第一道閘 {g1_total} 筆、第二道閘 {g2_total} 筆紀錄。")


def main():
    parser = argparse.ArgumentParser(description="將 2023-2026 雙閘歷史數據匯入 Neon Postgres")
    parser.add_argument("--json", type=str, default="dashboard_data.json", help="來源 JSON 檔案路徑（預設 dashboard_data.json）")
    parser.add_argument("--html", type=str, default="", help="（可選）改由舊版 HTML 解析")
    parser.add_argument("--overwrite", action="store_true", help="覆蓋 Neon 已有同日紀錄")
    parser.add_argument("--dry-run", action="store_true", help="僅預覽，不寫入 Neon")
    args = parser.parse_args()

    if args.html:
        g1_rows, g2_rows = parse_from_legacy_html(Path(args.html))
    else:
        g1_rows, g2_rows = parse_from_dashboard_json(Path(args.json))

    print(f"成功解析第一道閘：{len(g1_rows)} 筆（{g1_rows[0]['trade_date']} ~ {g1_rows[-1]['trade_date']}）")
    print(f"成功解析第二道閘：{len(g2_rows)} 筆（{g2_rows[0]['trade_date']} ~ {g2_rows[-1]['trade_date']}）")

    if args.dry_run:
        return

    database_url = os.getenv("NEON_DATABASE_URL")
    if not database_url:
        raise RuntimeError("請先設定環境變數 NEON_DATABASE_URL")
    import_to_neon(database_url, g1_rows, g2_rows, overwrite=args.overwrite)


if __name__ == "__main__":
    main()
