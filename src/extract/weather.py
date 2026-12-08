import psycopg
from config import get_env_variable
from src.extract.http_download import download
from src.extract.weather_model import Weather_Response
    
def extract_weather(url="https://cwaopendata.s3.ap-northeast-1.amazonaws.com/Observation/O-A0001-001.json"):
    size_limit = 10*1024*1024
    budget_second = 30
    body = download(url, budget_second, size_limit)
    return body 

def store_raw(body,conn):
    row = conn.execute("insert into weather(body) values (%s) returning id",(body,)).fetchone()
    id = row[0]
    return id
def store_weather_observation(conn, raw_id):
    raw = conn.execute("select body from weather where id= %s",(raw_id,)).fetchone()
    if raw is None:
        raise ValueError(f"找不到 id={raw_id} 的 weather 原始資料")
    body = raw[0]
    r=Weather_Response.model_validate_json(body)
    with conn.transaction():
        for station in r.stations:
            conn.execute(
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
def ingest_weather(dsn=None):
    if dsn is None:
        dsn = get_env_variable("YOUBIKE_DATABASE_URL")
    body = extract_weather()
    with psycopg.connect(dsn,autocommit = True) as conn:
        id = store_raw(body,conn)
        store_weather_observation(conn,id)
    return id


        
if __name__ == "__main__":
    dsn = get_env_variable("YOUBIKE_TEST_DATABASE_URL")
    ingest_weather(dsn)

