import copy
import json
import pytest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import psycopg
import src.extract.weather as weather
from src.extract.weather import extract_weather, store_raw, store_weather_observation, observation_key
import src.extract.quarantine as quarantine
import src.extract.weather_model as weather_model
from src.extract.weather_model import Weather_Stations

@pytest.fixture(scope="module")
def weather_body():
    return extract_weather()  # 每次真的去抓，整個檔只抓一次

def good_stations(stations):
    """ 用正式程式同一套驗證，挑出通過模型驗證與重複判斷的站：[(row_index, 驗過的 station)]（還沒經過 DB 的 CHECK）；
        氣象署本身也可能有壞站，測試要改的站從這裡挑 """
    good, _ = quarantine.partition_rows(stations, Weather_Stations.validate_python, observation_key)
    return good

def test_same_table_update_twice(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)  # 氣象署本身壞站超過 1% 時，這支要驗的是重播不變，不是門檻
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    raw_id = store_raw(weather_body, test_conn)
    first_counts = store_weather_observation(test_conn, raw_id)
    before = test_conn.execute("select * from weather_observation where raw_id = %s order by station_id", (raw_id,)).fetchall()
    second_counts = store_weather_observation(test_conn, raw_id)
    after = test_conn.execute("select * from weather_observation where raw_id = %s order by station_id", (raw_id,)).fetchall()
    assert after == before
    # 回傳的三個數字是 run_status 的筆數：第一次全部寫進去，第二次發布時間沒變，全部算「沒寫」
    inserted, skipped, rejected = first_counts
    assert inserted == len(before)
    assert skipped == 0
    assert second_counts == (0, inserted, rejected)

def quarantined(conn, raw_id):
    result = conn.execute("select row_index from ops.quarantine_records where source = 'weather' and artifact_id = %s order by row_index", (raw_id,))
    return result.fetchall()

def observation_count(conn, raw_id):
    result = conn.execute("select count(*) from weather_observation where raw_id = %s", (raw_id,))
    first_row = result.fetchone()
    return first_row[0]

def raw_exists(conn, raw_id):
    # 回傳 True／False：這份原始回應還在不在 weather 表
    result = conn.execute("select exists(select 1 from weather where id = %s)", (raw_id,))
    first_row = result.fetchone()
    return first_row[0]

def check_good_station(conn, station_id, observe_time):
    # 回傳 True／False：這站這個時間有沒有寫進表（主鍵是站＋時間，最多一列）
    # 也要比觀測時間：同一站在原文裡可能還有別的時間，那一列照常寫入，不該算進來
    result = conn.execute("select exists(select 1 from weather_observation where station_id = %s and observe_time = %s)",
                          (station_id, observe_time))
    first_row = result.fetchone()
    return first_row[0]

# weather_body 是即時抓的，氣象署本身也可能有壞站：只確認我們弄壞的那幾站在 quarantine，
# 而且每一站不是寫進去、就是進 quarantine（兩邊加起來是總站數），不寫死只有哪幾列
def check_bad_station(conn, raw_id, stations, broken):
    rows = quarantined(conn, raw_id)
    for row_index in broken:
        assert (row_index,) in rows  # 弄壞的那站一定在 quarantine
    assert observation_count(conn, raw_id) == len(stations) - len(rows)

def set_latitude(station, value):
    station["GeoInfo"]["Coordinates"][1]["StationLatitude"] = value  # 模型讀的就是 Coordinates[1]（WGS84）

# 一站壞掉：那站進 quarantine，其他站照寫、不丟錯
# 門檻調到 50%：站數不固定
def test_db_rejected_station_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    index = good[-1][0]
    set_latitude(stations[index], "91")  # 模型放行、DB 的 CHECK 擋：savepoint 只回滾這一站
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    check_bad_station(test_conn, raw_id, stations, [index])

def test_station_id_with_nul_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    index = good[0][0]
    stations[index]["StationId"] += "\u0000"  # 模型放行；PostgreSQL text 存不了 \u0000 → DataError
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    check_bad_station(test_conn, raw_id, stations, [index])
    result = test_conn.execute("select source_row from ops.quarantine_records where source = 'weather' and artifact_id = %s and row_index = %s", (raw_id, index))
    first_row = result.fetchone()
    source_row = first_row[0]
    assert source_row["StationId"].endswith("\\u0000")  # 換成看得到的跳脫文字才存得進 jsonb

def test_invalid_station_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    index = good[0][0]
    del stations[index]["StationId"]  # 只有一站模型不合格
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    check_bad_station(test_conn, raw_id, stations, [index])

def test_same_moment_two_timezones_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    index, station = good[0]
    duplicate = copy.deepcopy(stations[index])
    # 換成 UTC 寫法：跟 weather.observation_key 一樣轉成 UTC，才會撞到同一個鍵
    observe_time_utc = station.observe_time.astimezone(timezone.utc)
    duplicate["ObsTime"]["DateTime"] = observe_time_utc.isoformat()  # 同一刻、不同寫法
    # 原文本來就是 UTC 寫法的話，兩邊字串一樣，測不到「不同寫法算同一個」
    assert duplicate["ObsTime"]["DateTime"] != stations[index]["ObsTime"]["DateTime"]
    stations.append(duplicate)
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    check_bad_station(test_conn, raw_id, stations, [index, len(stations) - 1])
    station_id = stations[index]["StationId"]
    assert not check_good_station(test_conn, station_id, station.observe_time)  # 不知道哪一列才對，這站這個時間都不寫

# observation_key 自己的規則：上面幾支的「好站」也是用它挑的，鍵寫得太粗（例如只看站號）那幾支抓不到，
# 所以用手寫的站、寫死答案再測一次
def test_observation_key():
    taipei = timezone(timedelta(hours=8))
    station_1_taipei = SimpleNamespace(station_id="S1", observe_time=datetime(2026, 12, 18, 16, 0, tzinfo=taipei))
    station_1_utc = SimpleNamespace(station_id="S1", observe_time=datetime(2026, 12, 18, 8, 0, tzinfo=timezone.utc))
    station_2_same_time = SimpleNamespace(station_id="S2", observe_time=datetime(2026, 12, 18, 16, 0, tzinfo=taipei))
    station_1_next_hour = SimpleNamespace(station_id="S1", observe_time=datetime(2026, 12, 18, 17, 0, tzinfo=taipei))

    key_1_taipei = observation_key(station_1_taipei)
    # 同一站、同一刻，只是 +08:00 和 UTC 寫法不同：是同一筆觀測
    assert key_1_taipei == observation_key(station_1_utc)
    # 不同站、同一時間：不是同一筆
    assert key_1_taipei != observation_key(station_2_same_time)
    # 同一站、不同時間：不是同一筆
    assert key_1_taipei != observation_key(station_1_next_hour)

# 寫進 DB 之後才超過門檻：好站已經寫了、壞站還沒寫進 quarantine，要整份一起回滾
def test_db_rolls_back_when_bad_ratio_exceeded(test_conn, weather_body, monkeypatch):
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    # 門檻設成「寫入前的壞站比例」：寫入前剛好沒超過，DB 再擋一站就超過，
    # 確定丟錯的是寫入後那次檢查，不是寫入前那次（氣象署本身可能就有壞站，比例不固定）
    bad_before_db = len(stations) - len(good)
    limit = bad_before_db / len(stations)
    # 第一次故意放行，為了測試
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", limit)
    # 要先清：測試庫已經有同一小時、同一發布時間的舊列時，upsert 一列都不會寫成這次的 raw_id，
    # 下面數到 0 就不是因為回滾，測不到東西
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    k = good[0][0]
    # 前面改掉 bad ratio，這裡多 insert 一個 error 就超過了比例
    set_latitude(stations[k], "91")
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    with pytest.raises(ValueError) as error_info:
        store_weather_observation(test_conn, raw_id)
    # 錯誤訊息開頭是「壞站數/總站數」：寫入前那次的壞站數是 bad_before_db，
    # 比它多才代表是寫入後那次丟的（至少多了 DB 擋的那一站）
    message = str(error_info.value)
    bad_count_text = message.split("/")[0]
    assert int(bad_count_text) > bad_before_db
    assert observation_count(test_conn, raw_id) == 0  # 已經寫的好站一起回滾
    assert quarantined(test_conn, raw_id) == []        # 整份擋不寫 quarantine
    assert raw_exists(test_conn, raw_id)               # 原始回應還在，規則修好可以重播

# 規則修好後重播同一份 raw：原本被擋的站補進正式表、quarantine 的舊紀錄消失
def test_replay_after_rule_fix(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    test_conn.execute("delete from weather_observation")  # 先清空，這次寫入才不會撞到舊列；測試結束 rollback 會還原
    index, station = good[0]
    stations[index]["WeatherElement"]["Now"]["Precipitation"] = "T"  # T 是雨跡，現在的規則認得
    raw_id = store_raw(json.dumps(data).encode(), test_conn)

    # 第一次：假裝規則還沒修好，不認得 T，這站會被擋
    old_rules = weather_model.codes
    new_rules = old_rules - {"T"}
    monkeypatch.setattr(weather_model, "codes", new_rules)
    store_weather_observation(test_conn, raw_id)
    assert (index,) in quarantined(test_conn, raw_id)  # 重播前在 quarantine
    assert not check_good_station(test_conn, station.station_id, station.observe_time)  # 重播前還沒寫進正式表

    # 第二次：規則修好了，重播同一份 raw
    monkeypatch.setattr(weather_model, "codes", old_rules)
    store_weather_observation(test_conn, raw_id)
    assert check_good_station(test_conn, station.station_id, station.observe_time)  # 補進正式表
    assert (index,) not in quarantined(test_conn, raw_id)  # 舊紀錄消失

# 欄位契約（D43）：官方改格式的三種樣子。每一站都改：官方改格式是整份一起變；
# 只壞一站會進 quarantine、不丟錯，每站都壞（超過 1%）才一定整批擋
def drop_station_id(station):
    # key 不見
    del station["StationId"]

def rename_air_temperature(station):
    # key 改名，值不變
    element = station["WeatherElement"]
    element["AirTemp"] = element.pop("AirTemperature")

def drop_timezone(station):
    # key 還在，值的格式變了："2026-12-07T13:00:00+08:00" → "2026-12-07T13:00:00"
    obs = station["ObsTime"]
    obs["DateTime"] = obs["DateTime"][:19]

@pytest.mark.parametrize("break_station", [drop_station_id, rename_air_temperature, drop_timezone])
def test_format_change_stops_whole_raw(test_conn, weather_body, break_station):
    data = json.loads(weather_body)
    for station in data["cwaopendata"]["dataset"]["Station"]:
        break_station(station)
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    # 每一站都驗不過，寫入前的 check_bad_ratio 就丟 ValueError（壞站比例超過 1%）
    with pytest.raises(ValueError):
        store_weather_observation(test_conn, raw_id)
    # 寫入前就擋了，一列都沒寫，所以不用先清空 weather_observation
    assert observation_count(test_conn, raw_id) == 0  # 整份停：一列都沒寫
    assert quarantined(test_conn, raw_id) == []        # 寫入前就整份擋，也不寫 quarantine
    assert raw_exists(test_conn, raw_id)              # 原始回應還在，規則修好可以重播

# 擷取的執行紀錄：ingest_weather 用自己的 autocommit 連線，寫進去就真的存了，測完要自己刪
FAILED_SLOT = datetime(2099, 1, 1, tzinfo=timezone.utc)

@pytest.fixture
def run_conn(test_dsn, test_conn):  # test_conn 會先確認連的是測試庫
    started = datetime.now(timezone.utc)
    with psycopg.connect(test_dsn, autocommit=True) as conn:
        last_raw_id = conn.execute("select coalesce(max(id), 0) from weather").fetchone()[0]
        yield conn
        # 測試中途失敗也會跑到這裡：測試開始之後存的 raw、它寫的觀測和壞列、這次的執行紀錄（含 2099 那筆）都刪掉
        conn.execute("delete from weather_observation where raw_id > %s", (last_raw_id,))
        conn.execute("delete from ops.quarantine_records where source = 'weather' and artifact_id > %s", (last_raw_id,))
        conn.execute("delete from weather where id > %s", (last_raw_id,))
        conn.execute("delete from run_status where source = 'weather' and slot_time >= %s", (started,))

def test_download_failure_is_recorded(test_dsn, run_conn, monkeypatch):
    # 下載失敗：沒有 raw，但 run_status 要有一筆 failed，runbook 才查得到原因
    def broken_download():
        raise ConnectionError("CWA is down")
    monkeypatch.setattr(weather, "extract_weather", broken_download)
    with pytest.raises(ConnectionError):
        weather.ingest_weather(test_dsn, slot_time=FAILED_SLOT, retry_count=2)
    rows = run_conn.execute(
        "select status, error_code, retry_count from run_status where source = 'weather' and slot_time = %s",
        (FAILED_SLOT,)).fetchall()
    assert rows == [("failed", "CWA is down", 2)]

def test_manual_run_without_slot_time(test_dsn, run_conn, weather_body, monkeypatch):
    # 手動跑不給 slot_time：用現在的時間記一筆 succeeded，三個數字加起來是總站數
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    for station in stations:
        # 觀測時間改到 2099 年：不會更新到測試庫原有的觀測，清理時也就不會誤刪
        station["ObsTime"]["DateTime"] = "2099-01-01T00:00:00+08:00"
    body = json.dumps(data).encode()
    monkeypatch.setattr(weather, "extract_weather", lambda: body)
    started = datetime.now(timezone.utc)
    weather.ingest_weather(test_dsn)
    row = run_conn.execute(
        "select status, slot_time, inserted_count + skipped_count + rejected_count from run_status"
        " where source = 'weather' and slot_time >= %s", (started,)).fetchone()
    status, slot_time, station_count = row
    assert status == "succeeded"
    assert slot_time - started < timedelta(minutes=1)
    assert station_count == len(stations)
