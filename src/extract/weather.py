import argparse
import logging
import psycopg
from datetime import datetime as DateTime, timezone
from config import get_env_variable
from src.extract.http_download import download
from src.extract.weather_model import Weather_Response, Weather_Stations
from src.extract.quarantine import partition_rows, check_bad_ratio, insert_each, finish_quarantine
from src.run_status import record_run
    
def extract_weather(url="https://cwaopendata.s3.ap-northeast-1.amazonaws.com/Observation/O-A0001-001.json"):
    size_limit = 10*1024*1024
    budget_second = 30
    body = download(url, budget_second, size_limit)
    return body 

def store_raw(body,conn):
    row = conn.execute("insert into weather(body) values (%s) returning id",(body,)).fetchone()
    id = row[0]
    return id

def observation_key(station):
    """ 判斷重複用的鍵：站號＋觀測時間（正式程式和測試共用同一個） """
    # 時間先轉成 UTC：同一刻的不同寫法（+08:00／Z）才會算同一個
    observe_time_utc = station.observe_time.astimezone(timezone.utc)
    # 用字串當鍵：重複時錯誤訊息會直接印出這個鍵，字串才好讀
    return f"{station.station_id} {observe_time_utc.isoformat()}"

def store_weather_observation(conn, raw_id, run_id=None):
    """ 回傳三個數字：寫進去的站、沒有比較新所以沒寫的站、被擋下的壞站 """
    raw = conn.execute("select body from weather where id= %s",(raw_id,)).fetchone()
    if raw is None:
        raise ValueError(f"找不到 id={raw_id} 的 weather 原始資料")
    body = raw[0]
    r = Weather_Response.model_validate_json(body)  # 外層：發布時間、站的陣列不是空的；壞了整批擋
    rows = r.stations  # 每站的原文，還沒驗

    # 第一、二關：整份驗、壞站引去 quarantine；同一站同一個觀測時間出現超過一次也引去
    good, bad = partition_rows(rows, Weather_Stations.validate_python, observation_key)
    check_bad_ratio(bad, len(rows))
    unchanged = 0
    def upsert(station):
        nonlocal unchanged
        result = conn.execute(
            """
            INSERT INTO weather_observation
            (raw_id,station_id,latitude,longitude,publish_time,observe_time,
            temperature,temperature_code,humidity,humidity_code,
            wind_speed,wind_speed_code,pressure,pressure_code,
            rainfall_daily_cumulative,rainfall_code)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (station_id,observe_time) DO UPDATE SET
            raw_id = excluded.raw_id,
            latitude = excluded.latitude,
            longitude = excluded.longitude,
            publish_time = excluded.publish_time,
            temperature = excluded.temperature,
            temperature_code = excluded.temperature_code,
            humidity = excluded.humidity,
            humidity_code = excluded.humidity_code,
            wind_speed = excluded.wind_speed,
            wind_speed_code = excluded.wind_speed_code,
            pressure = excluded.pressure,
            pressure_code = excluded.pressure_code,
            rainfall_daily_cumulative = excluded.rainfall_daily_cumulative,
            rainfall_code = excluded.rainfall_code,
            ingested_at = now()
            WHERE excluded.publish_time > weather_observation.publish_time
            """, (raw_id,station.station_id,station.Latitude,station.Longitude,r.published_at,station.observe_time,
                  station.Temperature,station.Temperature_code,station.Humidity,station.Humidity_code,
                  station.WindSpeed,station.WindSpeed_code,station.Pressure,station.Pressure_code,
                  station.RainfallDailyCumulative,station.RainfallDailyCumulative_code))
        if result.rowcount == 0:
            unchanged += 1  # 發布時間沒有比較新，DB 沒有寫
    with conn.transaction():
        # 第三關：每站一個 savepoint，DB 擋下的只回滾那一站
        passed = insert_each(conn, good, upsert, rows, bad)  # 沒出錯的站數，包含沒寫的
        finish_quarantine(conn, "weather", raw_id, rows, bad, run_id)  # 超過門檻：外層 transaction 一起回滾
    inserted = passed - unchanged
    return inserted, unchanged, len(bad)

def ingest_weather(dsn=None, slot_time=None, retry_count=0):
    """ slot_time 是這一輪的時間，DAG 會傳；手動跑沒給就用現在 """
    if dsn is None:
        dsn = get_env_variable("YOUBIKE_DATABASE_URL")
    if slot_time is None:
        slot_time = DateTime.now(timezone.utc)
    with psycopg.connect(dsn,autocommit = True) as conn:
        # 下載也包在裡面：下載失敗才會留下失敗紀錄
        with record_run(conn, "weather", slot_time, retry_count) as run:
            body = extract_weather()
            id = store_raw(body,conn)
            run.inserted, run.skipped, run.rejected = store_weather_observation(conn, id, run.run_id)
    return id

def replay_weather(raw_id):
    """ 重播正式庫裡一份已經存好的 raw：不下載、不存新的 raw，用現在的規則重新驗證。
        補進原本沒寫進去的站；已經寫進去的站，這份 raw 的發布時間比較新才會更新 """
    dsn = get_env_variable("YOUBIKE_DATABASE_URL")
    with psycopg.connect(dsn, autocommit=True) as conn:
        store_weather_observation(conn, raw_id)

if __name__ == "__main__":
    # 預設只顯示 WARNING 以上，要設成 INFO 才看得到重播完成的訊息
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger(__name__)
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw_id", type=int, nargs="+", help="重播正式庫的這幾份 raw（正式庫 weather.id），避開每小時 :23 的排程；沒給就抓一份新的，寫進測試庫")
    args = parser.parse_args()
    if args.raw_id is None:
        dsn = get_env_variable("YOUBIKE_TEST_DATABASE_URL")
        ingest_weather(dsn)
    else:
        for raw_id in args.raw_id:
            replay_weather(raw_id)
            logger.info("raw_id=%s 重播完成", raw_id)  # 中途失敗會停：看得到停在哪一份

