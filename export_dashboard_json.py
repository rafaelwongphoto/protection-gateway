import os
import json
import argparse
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv()


def export_dashboard_json(database_url: str, output_path: str = "dashboard_data.json", gate1_limit: int = 180, gate2_limit: int = 1200):
    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            # 讀取第一道閘（最新在前）
            cur.execute("""
                SELECT
                    trade_date::TEXT,
                    source,
                    new_highs_52w,
                    new_lows_52w,
                    total_sample,
                    mbg_ratio::FLOAT
                FROM gate1_breadth
                ORDER BY trade_date DESC
                LIMIT %s;
            """, (gate1_limit,))
            g1_rows = [
                {
                    "date": r[0],
                    "time": "EOD",
                    "source": r[1],
                    "new_highs_52w": int(r[2]),
                    "new_lows_52w": int(r[3]),
                    "total_sample": int(r[4]),
                    "mbg_ratio": round(float(r[5]), 2),
                }
                for r in cur.fetchall()
            ]

            # 讀取第二道閘（由舊到新排序，方便前端計算滾動百分位）
            cur.execute("""
                SELECT
                    trade_date::TEXT,
                    universe_count,
                    top10_count,
                    top10_median_1m::FLOAT,
                    all_median_1m::FLOAT,
                    spread_pp::FLOAT
                FROM (
                    SELECT * FROM gate2_rs_readings
                    ORDER BY trade_date DESC
                    LIMIT %s
                ) sub
                ORDER BY trade_date ASC;
            """, (gate2_limit,))
            g2_rows = [
                {
                    "date": r[0],
                    "universe_count": int(r[1]),
                    "top10_count": int(r[2]),
                    "top10_median_1m": round(float(r[3]), 2) if r[3] is not None else None,
                    "all_median_1m": round(float(r[4]), 2) if r[4] is not None else None,
                    "spread_pp": round(float(r[5]), 2),
                }
                for r in cur.fetchall()
            ]

    payload = {
        "meta": {
            "schema_version": "2.0",
            "source": "Neon Postgres (Polygon.io EOD)",
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "gate1_latest_date": g1_rows[0]["date"] if g1_rows else None,
            "gate2_latest_date": g2_rows[-1]["date"] if g2_rows else None,
            "gate1_count": len(g1_rows),
            "gate2_count": len(g2_rows),
        },
        "gate1": g1_rows,
        "gate2": g2_rows,
    }

    out = Path(output_path)
    out.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"已成功匯出 {out.resolve()}（第一道閘 {len(g1_rows)} 筆｜第二道閘 {len(g2_rows)} 筆）")


def main():
    parser = argparse.ArgumentParser(description="從 Neon Postgres 匯出前端專用的 dashboard_data.json")
    parser.add_argument("--output", type=str, default="dashboard_data.json", help="輸出 JSON 路徑")
    args = parser.parse_args()

    database_url = os.getenv("NEON_DATABASE_URL")
    if not database_url:
        raise RuntimeError("請先設定環境變數 NEON_DATABASE_URL")

    export_dashboard_json(database_url, args.output)


if __name__ == "__main__":
    main()
