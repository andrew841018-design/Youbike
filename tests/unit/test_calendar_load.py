from src.extract import office_calendar
import pytest
from datetime import date
# 測試都用 2099 年：沒有人會用的年份，不會碰到測試庫裡真的 2026、2027 日曆，清理時也能整年刪
YEAR = 2099
# ingest_calendar 收 Airflow 給的 UTC 時間字串、自己轉台北年份；這個時間是台北 2099-01-01 03:41（UTC 還是 2098-12-31），
# 沒先轉台北時間會算成 2098，查 calendar_url 時 KeyError，兩個測試都會失敗；calendar_url 沒有 2100，所以不會去抓明年
RUN_TIME = "2098-12-31 19:41:00+00:00"

# 假的辦公日曆 CSV，代替真的下載；欄名跟官方檔一樣。三天就夠：模型不要求整年，只要求日期在同一年、星期對、不重複
# v1：原本那一版
CALENDAR_V1 = (
    "西元日期,星期,是否放假,備註\n"
    "20990101,四,2,開國紀念日\n"
    "20990102,五,0,\n"
    "20990103,六,2,\n"
).encode("utf-8")
# v2：官方修訂版，只有 20990102 改成放假
CALENDAR_V2 = (
    "西元日期,星期,是否放假,備註\n"
    "20990101,四,2,開國紀念日\n"
    "20990102,五,2,調整放假\n"
    "20990103,六,2,\n"
).encode("utf-8")

# 欄位契約（D43）用的檔：都從 CALENDAR_V1 改一個地方，模擬官方改格式
# 備註改名：表頭的「備註」換成「說明」（備註拿掉 default=None 之後才會擋）
CALENDAR_NOTE_RENAMED = (
    "西元日期,星期,是否放假,說明\n"
    "20990101,四,2,開國紀念日\n"
    "20990102,五,0,\n"
    "20990103,六,2,\n"
).encode("utf-8")
# 拿掉是否放假：表頭和每一列都少這一欄
CALENDAR_NO_DAY_OFF = (
    "西元日期,星期,備註\n"
    "20990101,四,開國紀念日\n"
    "20990102,五,\n"
    "20990103,六,\n"
).encode("utf-8")
# 日期改格式：欄名都沒變，8 位數字改成有斜線的寫法
CALENDAR_SLASH_DATE = (
    "西元日期,星期,是否放假,備註\n"
    "2099/01/01,四,2,開國紀念日\n"
    "2099/01/02,五,0,\n"
    "2099/01/03,六,2,\n"
).encode("utf-8")

def use_fake_calendar(monkeypatch, body):
    # 給 calendar_url 暫時加 2099：store_raw 會把網址存進 source_url，沒有這筆會 KeyError（這個網址不會真的被打）
    monkeypatch.setitem(office_calendar.calendar_url, YEAR, "https://example.invalid/2099.csv")
    # 把 office_calendar 裡的 extract_calendar 換成直接回傳 body：ingest_calendar 拿到的就是假的，不會連網
    # 假的跟原本一樣收 year 一個參數；測完 monkeypatch 會把這兩個都換回原本的
    monkeypatch.setattr(office_calendar, "extract_calendar", lambda year: body)

def calendar_ids(conn):
    # calendar 裡 2099 的原始檔 id，由舊到新（後存的 id 比較大）
    rows = conn.execute("select id from calendar where year = %s order by id", (YEAR,)).fetchall()
    return [row[0] for row in rows]

def delete_year(conn):
    ids = calendar_ids(conn)
    # 先刪 calendar_day（2099 那幾份檔寫進去的日子），再刪 calendar（2099 的原始檔）：calendar_day.raw_id 指向 calendar.id
    conn.execute("delete from calendar_day where raw_id = any(%s)", (ids,))
    conn.execute("delete from calendar where year = %s", (YEAR,))
    # ingest_calendar 每跑一次記一筆 run_status，slot_time 就是 RUN_TIME
    conn.execute("delete from run_status where source = 'calendar' and slot_time = %s", (RUN_TIME,))
    # 一定要 commit：ingest_calendar 用自己的連線寫入，沒 commit 的刪除它看不到，而且那些列被鎖住，它寫同一筆時會一直等；
    # test_conn 最後的 rollback 也會把沒 commit 的刪除復原
    conn.commit()

@pytest.fixture
def clean_year(test_conn):
    # 測試前刪：上次跑到一半被中斷的話，可能留著 2099
    delete_year(test_conn)
    yield
    # 測試後刪：ingest_calendar 寫進去就真的存了；留著的話，測試庫跑 dbt build 時 dim_date 會多出 2099
    delete_year(test_conn)

def calendar_day_ids(conn):
    # calendar_day 裡 2099 年的每一天，整列拿出來（含 ingested_at），照日期排
    return conn.execute(
        "select local_date, raw_id, is_day_off, note, ingested_at from calendar_day"
        " where local_date >= %s and local_date < %s order by local_date",
        (date(YEAR, 1, 1), date(YEAR + 1, 1, 1))).fetchall()

def calendar_runs(conn):
    # 2099 這幾次執行的紀錄，舊的在前：(狀態, 錯誤, 寫進去的天數, 沒寫的天數)
    return conn.execute(
        "select status, error_code, inserted_count, skipped_count from run_status"
        " where source = 'calendar' and slot_time = %s order by started_at", (RUN_TIME,)).fetchall()

def test_same_version_replay_fills_missing_days(test_conn, monkeypatch, clean_year):
    # 同版重播：原始檔已經 commit，寫日子時當掉；同一份檔再跑，缺的日子要補齊，已經齊了就不動
    use_fake_calendar(monkeypatch, CALENDAR_V1)
    real_store_calendar_day = office_calendar.store_calendar_day  # 先留住原本的，再換掉
    calls = []

    def crash_first_time(conn, raw_id):
        calls.append(raw_id)
        if len(calls) == 1:
            raise RuntimeError("simulated crash")  # 第一次：一天都還沒寫就當掉
        return real_store_calendar_day(conn, raw_id)  # 之後：照原本的做

    monkeypatch.setattr(office_calendar, "store_calendar_day", crash_first_time)

    with pytest.raises(RuntimeError, match="simulated crash"):
        office_calendar.ingest_calendar(RUN_TIME)
    ids = calendar_ids(test_conn)
    assert len(ids) == 1                   # 原始檔已經 commit 了
    assert calendar_day_ids(test_conn) == []  # 但一天都還沒寫

    office_calendar.ingest_calendar(RUN_TIME)  # 同一份檔再跑一次（改 Ⓐ 之前的程式在這裡會跳過，一天都不寫）
    raw = calendar_day_ids(test_conn)
    assert [day[:2] for day in raw] == [
        (date(YEAR, 1, 1), ids[0]),
        (date(YEAR, 1, 2), ids[0]),
        (date(YEAR, 1, 3), ids[0]),
    ]

    office_calendar.ingest_calendar(RUN_TIME)    # 已經齊了，再跑一次
    assert calendar_day_ids(test_conn) == raw  # 每一列都沒變，連 ingested_at 都一樣
    # 三次執行都有紀錄：當掉那次是 failed；補齊那次寫 3 天；已經齊了那次 3 天都沒寫
    assert calendar_runs(test_conn) == [
        ("failed", "simulated crash", 0, 0),
        ("succeeded", None, 3, 0),
        ("succeeded", None, 0, 3),
    ]

def test_new_version_replaces_old_days(test_conn, monkeypatch, clean_year):
    # 來源修訂：同一年換成新的一份檔，新版本取代舊版本
    use_fake_calendar(monkeypatch, CALENDAR_V1)
    office_calendar.ingest_calendar(RUN_TIME)
    use_fake_calendar(monkeypatch, CALENDAR_V2)
    office_calendar.ingest_calendar(RUN_TIME)

    ids = calendar_ids(test_conn)
    assert len(ids) == 2  # 兩個版本的原始檔都留著
    new_id = ids[1]       # 後存的是 v2
    assert [day[:4] for day in calendar_day_ids(test_conn)] == [
        (date(YEAR, 1, 1), new_id, True, "開國紀念日"),
        (date(YEAR, 1, 2), new_id, True, "調整放假"),  # 改的那天：變成放假，備註跟著換
        (date(YEAR, 1, 3), new_id, True, None),
    ]

@pytest.mark.parametrize("body", [CALENDAR_NOTE_RENAMED, CALENDAR_NO_DAY_OFF, CALENDAR_SLASH_DATE],
                         ids=["note_renamed", "no_day_off", "slash_date"])
def test_format_change_stops_whole_file(test_conn, monkeypatch, clean_year, body):
    use_fake_calendar(monkeypatch, body)
    # pydantic 的 ValidationError 是 ValueError 的子類別
    with pytest.raises(ValueError):
        office_calendar.ingest_calendar(RUN_TIME)
    assert len(calendar_ids(test_conn)) == 1  # 原始檔已經 commit，還在
    assert calendar_day_ids(test_conn) == []  # 整份停：一天都沒寫
