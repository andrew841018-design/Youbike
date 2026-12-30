# 對帳：Metabase 上每張圖的數字，跟直接從來源表重算的一樣嗎。全部一樣結束碼是 0，有一張不一樣就是 1
import sys
from pathlib import Path

import psycopg

from config import get_env_variable
from metabase_api import call, login
from setup_dashboard import CARDS, find_by_name

CHECK_FOLDER = Path("sql/dashboard/check")

# dbt 還沒算完最新那一格的時候，來源表會比圖多一格，不是圖錯
MART_IS_UP_TO_DATE = """
    select (select max(last_ingested_at) from production_dbt.mart_station_hourly) = (select max(ingested_at) from response)
"""


def rows_on_metabase(token, saved_cards, name):
    card_id = find_by_name(saved_cards, name)
    result = call("POST", f"/card/{card_id}/query", token)
    if result["status"] != "completed":
        raise RuntimeError(f"{name} 查詢失敗：{result.get('error')}")
    return result["data"]["rows"]


def rows_from_source(conn, file):
    rows = []
    for row in conn.execute((CHECK_FOLDER / file).read_text(encoding="utf-8")):
        values = []
        for value in row:
            # SQL 算出來的百分比是 Decimal，Metabase 回的是 float，換成一樣的才能比
            if isinstance(value, (int, str)) or value is None:
                values.append(value)
            else:
                values.append(float(value))
        rows.append(values)
    return rows


def main():
    token = login()
    saved_cards = call("GET", "/card", token)
    all_same = True
    # 故意用跟 Metabase 不同的時區（Metabase 是 UTC）：圖的 SQL 忘了寫台北時間的話，兩邊會差 8 小時
    with psycopg.connect(get_env_variable("YOUBIKE_DATABASE_URL"), options="-c timezone=Asia/Taipei") as conn:
        up_to_date = conn.execute(MART_IS_UP_TO_DATE).fetchone()[0]
        if not up_to_date:
            sys.exit("還不能對帳：dbt 還沒算完最新一格。等 dbt_build 跑完再執行一次")
        for card in CARDS:
            if not (CHECK_FOLDER / card["file"]).exists():
                continue
            shown = rows_on_metabase(token, saved_cards, card["name"])
            expected = rows_from_source(conn, card["file"])
            if shown == expected:
                print(f"一樣（{len(shown)} 列）：{card['name']}")
                continue
            all_same = False
            print(f"不一樣：{card['name']}，圖上 {len(shown)} 列、重算 {len(expected)} 列")
            for shown_row, expected_row in zip(shown, expected):
                if shown_row != expected_row:
                    print("  圖上", shown_row)
                    print("  重算", expected_row)
    if not all_same:
        sys.exit(1)


if __name__ == "__main__":
    main()
