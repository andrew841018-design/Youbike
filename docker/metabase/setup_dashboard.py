# 建 Metabase 的管理帳號、資料庫連線、圖和儀表板。重跑時已經有的就更新，不會多一份
# 有沒有「已經有」是看標題：改了標題會變成新的一張，舊的要自己在 Metabase 刪掉
import json
import os
from pathlib import Path

from metabase_api import call, login

SQL_FOLDER = Path("sql/dashboard")
DATABASE_NAME = "YouBike（只讀）"
DASHBOARD_NAME = "台北 YouBike：哪站、什麼時候、什麼情況借不到或還不了"
PERCENT_AXIS = "「一站一小時」裡碰到過的比例（%）"

# 每張圖：SQL 檔名、標題、圖的種類、欄位（後面是畫面上顯示的名字）、在儀表板上的位置和大小
# 種類：table 是表格，line 是折線圖（橫軸都是 taipei_hour），scalar 是一個大字
CARDS = [
    {
        "file": "station_shortage.sql",
        "name": "1. 哪一站：最近 28 天最常借不到車或還不了車的 20 站",
        "display": "table",
        "columns": {
            "station": "站",
            "no_bike_percent": "借不到車的小時（%）",
            "no_bike_most_often_at": "最常在幾點借不到",
            "no_dock_percent": "還不了車的小時（%）",
            "no_dock_most_often_at": "最常在幾點還不了",
            "hour_count": "有資料的小時數",
        },
        "place": {"row": 3, "col": 0, "size_x": 12, "size_y": 14},
    },
    {
        "file": "shortage_by_hour.sql",
        "name": "2. 什麼時候：最近 28 天，上班日和放假日的每個小時",
        "display": "line",
        "columns": {
            "workday_no_bike_percent": "上班日借不到車",
            "workday_no_dock_percent": "上班日還不了車",
            "day_off_no_bike_percent": "放假日借不到車",
            "day_off_no_dock_percent": "放假日還不了車",
        },
        "place": {"row": 3, "col": 12, "size_x": 12, "size_y": 7},
    },
    {
        "file": "shortage_by_rain.sql",
        "name": "3. 什麼情況：最近 28 天，同一個小時有下雨和沒下雨",
        "display": "line",
        "columns": {
            "rain_no_bike_percent": "下雨借不到車",
            "rain_no_dock_percent": "下雨還不了車",
            "dry_no_bike_percent": "沒下雨借不到車",
            "dry_no_dock_percent": "沒下雨還不了車",
        },
        "place": {"row": 10, "col": 12, "size_x": 12, "size_y": 7},
    },
    {
        "file": "data_until.sql",
        "name": "資料更新到（台北時間）",
        "display": "scalar",
        "columns": {},
        "place": {"row": 0, "col": 0, "size_x": 24, "size_y": 3},
    },
]


def create_admin():
    properties = call("GET", "/session/properties")
    if properties["has-user-setup"]:
        return
    body = {
        "token": properties["setup-token"],
        "user": {
            "email": os.environ["METABASE_ADMIN_EMAIL"],
            "password": os.environ["METABASE_ADMIN_PASSWORD"],
            "first_name": "YouBike",
            "last_name": "Admin",
        },
        "prefs": {"site_name": "YouBike", "site_locale": "zh_TW"},
    }
    call("POST", "/setup", body=body)


def find_by_name(items, name):
    for item in items:
        if item["name"] == name:
            return item["id"]
    return None


def save_database(token):
    body = {
        "name": DATABASE_NAME,
        "engine": "postgres",
        # 用只讀帳號連：Metabase 上寫什麼 SQL 都改不了資料，也只看得到 marts
        "details": {
            "host": "postgres",
            "port": 5432,
            "dbname": "youbike",
            "user": "bi_reader",
            "password": os.environ["BI_READER_PASSWORD"],
        },
    }
    databases = call("GET", "/database", token)
    database_id = find_by_name(databases["data"], DATABASE_NAME)
    if database_id is None:
        database = call("POST", "/database", token, body)
        return database["id"]
    call("PUT", f"/database/{database_id}", token, body)
    return database_id


def save_card(token, database_id, card, saved_cards):
    settings = {}
    if card["display"] == "table":
        settings["column_settings"] = {}
        for column, title in card["columns"].items():
            # Metabase 規定這裡的鍵是一段 JSON 文字：["name","欄位"]
            key = json.dumps(["name", column], separators=(",", ":"))
            settings["column_settings"][key] = {"column_title": title}
    if card["display"] == "line":
        settings["graph.dimensions"] = ["taipei_hour"]
        settings["graph.metrics"] = list(card["columns"])
        settings["graph.x_axis.title_text"] = "台北時間（點）"
        settings["graph.y_axis.title_text"] = PERCENT_AXIS
        settings["series_settings"] = {}
        for column, title in card["columns"].items():
            settings["series_settings"][column] = {"title": title}
    body = {
        "name": card["name"],
        "display": card["display"],
        "dataset_query": {
            "type": "native",
            "native": {"query": (SQL_FOLDER / card["file"]).read_text(encoding="utf-8")},
            "database": database_id,
        },
        "visualization_settings": settings,
    }
    card_id = find_by_name(saved_cards, card["name"])
    if card_id is None:
        saved = call("POST", "/card", token, body)
        return saved["id"]
    call("PUT", f"/card/{card_id}", token, body)
    return card_id


def save_dashboard(token, card_ids):
    dashboards = call("GET", "/dashboard", token)
    dashboard_id = find_by_name(dashboards, DASHBOARD_NAME)
    if dashboard_id is None:
        dashboard = call("POST", "/dashboard", token, {"name": DASHBOARD_NAME})
        dashboard_id = dashboard["id"]
    dashcards = []
    for number, card in enumerate(CARDS, start=1):
        # id 是負數代表新增；沒列到的舊圖會被拿掉，所以重跑不會多一份
        dashcard = {"id": -number, "card_id": card_ids[card["file"]]}
        dashcard.update(card["place"])
        dashcards.append(dashcard)
    call("PUT", f"/dashboard/{dashboard_id}", token, {"dashcards": dashcards})
    return dashboard_id


def main():
    create_admin()
    token = login()
    database_id = save_database(token)
    saved_cards = call("GET", "/card", token)
    card_ids = {}
    for card in CARDS:
        card_ids[card["file"]] = save_card(token, database_id, card, saved_cards)
    dashboard_id = save_dashboard(token, card_ids)
    print(f"儀表板：http://localhost:13000/dashboard/{dashboard_id}")


if __name__ == "__main__":
    main()
