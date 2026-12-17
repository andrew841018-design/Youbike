import copy
import json
import pytest
from datetime import timezone
from src.extract.weather import extract_weather, store_raw, store_weather_observation, observation_key
import src.extract.quarantine as quarantine
from src.extract.weather_model import Weather_Stations

@pytest.fixture(scope="module")
def weather_body():
    return extract_weather()  # 每次真的去抓，整個檔只抓一次

def good_stations(stations):
    """ 用正式程式同一套驗證，挑出通過模型驗證與重複判斷的站：[(row_index, 驗過的 station)]（還沒經過 DB 的 CHECK）；
        氣象署本身也可能有壞站，測試要改的站、要清的小時都從這裡來 """
    good, _ = quarantine.partition_rows(stations, Weather_Stations.validate_python, observation_key)
    return good

def clear_same_hour(conn, good):
    # 測試庫可能已經有同一小時的列（手動跑過最外層），先在這個測試的交易裡刪掉；測試結束 rollback 會還原
    hours = set()
    for _, station in good:
        hours.add(station.observe_time)
    hours = list(hours)
    conn.execute("delete from weather_observation where observe_time = any(%s::timestamptz[])", (hours,))

def test_same_table_update_twice(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)  # 氣象署本身壞站超過 1% 時，這支要驗的是重播不變，不是門檻
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    clear_same_hour(test_conn, good_stations(stations))
    raw_id = store_raw(weather_body, test_conn)
    store_weather_observation(test_conn, raw_id)
    before = test_conn.execute("select * from weather_observation where raw_id = %s order by station_id", (raw_id,)).fetchall()
    store_weather_observation(test_conn, raw_id)
    after = test_conn.execute("select * from weather_observation where raw_id = %s order by station_id", (raw_id,)).fetchall()
    assert after == before

def quarantined(conn, raw_id):
    result = conn.execute("select row_index from ops.quarantine_records where source = 'weather' and artifact_id = %s order by row_index", (raw_id,))
    return result.fetchall()

def observation_count(conn, raw_id):
    result = conn.execute("select count(*) from weather_observation where raw_id = %s", (raw_id,))
    first_row = result.fetchone()
    return first_row[0]

def raw_count(conn, raw_id):
    result = conn.execute("select count(*) from weather where id = %s", (raw_id,))
    first_row = result.fetchone()
    return first_row[0]

def station_observation_count(conn, raw_id, station_id):
    result = conn.execute("select count(*) from weather_observation where raw_id = %s and station_id = %s", (raw_id, station_id))
    first_row = result.fetchone()
    return first_row[0]

# weather_body 是即時抓的，氣象署本身也可能有壞站：只確認我們弄壞的那幾站在 quarantine，
# 而且每一站不是寫進去、就是進 quarantine（兩邊加起來是總站數），不寫死只有哪幾列
def assert_split(conn, raw_id, stations, broken):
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
    clear_same_hour(test_conn, good)
    k = good[-1][0]
    set_latitude(stations[k], "91")  # 模型放行、DB 的 CHECK 擋：savepoint 只回滾這一站
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    assert_split(test_conn, raw_id, stations, [k])

def test_station_id_with_nul_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    clear_same_hour(test_conn, good)
    k = good[0][0]
    stations[k]["StationId"] += "\u0000"  # 模型放行；PostgreSQL text 存不了 \u0000 → DataError
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    assert_split(test_conn, raw_id, stations, [k])
    result = test_conn.execute("select source_row from ops.quarantine_records where source = 'weather' and artifact_id = %s and row_index = %s", (raw_id, k))
    first_row = result.fetchone()
    source_row = first_row[0]
    assert source_row["StationId"].endswith("\\u0000")  # 換成看得到的跳脫文字才存得進 jsonb

def test_invalid_station_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    clear_same_hour(test_conn, good)
    k = good[0][0]
    del stations[k]["StationId"]  # 只有一站模型不合格
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    assert_split(test_conn, raw_id, stations, [k])

def test_same_observation_twice_goes_to_quarantine(test_conn, weather_body, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    data = json.loads(weather_body)
    stations = data["cwaopendata"]["dataset"]["Station"]
    good = good_stations(stations)
    clear_same_hour(test_conn, good)
    k, station = good[0]
    duplicate = copy.deepcopy(stations[k])
    # 換成 UTC 寫法：跟 weather.observation_key 一樣轉成 UTC，才會撞到同一個鍵
    observe_time_utc = station.observe_time.astimezone(timezone.utc)
    duplicate["ObsTime"]["DateTime"] = observe_time_utc.isoformat()  # 同一刻、不同寫法
    # 原文本來就是 UTC 寫法的話，兩邊字串一樣，測不到「不同寫法算同一個」
    assert duplicate["ObsTime"]["DateTime"] != stations[k]["ObsTime"]["DateTime"]
    stations.append(duplicate)
    raw_id = store_raw(json.dumps(data).encode(), test_conn)
    store_weather_observation(test_conn, raw_id)
    assert_split(test_conn, raw_id, stations, [k, len(stations) - 1])
    station_id = stations[k]["StationId"]
    assert station_observation_count(test_conn, raw_id, station_id) == 0  # 不知道哪一列才對，這站都不寫

# 欄位契約（D43）：官方改格式的三種樣子。每一站都改：官方改格式是整份一起變；
# 而且第 3 步之後只壞一站會進 quarantine、不丟錯，每站都壞（超過 1%）才一定整批擋，這支到時候不用改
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
    # pydantic 的 ValidationError 是 ValueError 的子類別；第 3 步整批擋也丟 ValueError 的話，這裡不用改
    with pytest.raises(ValueError):
        store_weather_observation(test_conn, raw_id)
    # 模型在寫入前就擋了，一列都沒寫，所以不用先 clear_same_hour
    assert observation_count(test_conn, raw_id) == 0  # 整份停：一列都沒寫
    assert raw_count(test_conn, raw_id) == 1          # 原始回應還在，規則修好可以重播
