from src.extract.http_download import download
from config import get_env_variable
import psycopg
import csv
import io
from datetime import datetime as Datetime
from zoneinfo import ZoneInfo
from src.extract.office_calendar_model import Office_Calendar
from src.run_status import record_run

# 每年的行政機關辦公日曆 CSV 網址（data.gov.tw 資料集 14718 的檔案清單）；網址沒有規則可以從年份推出來，只能查表
calendar_url = {
    2026: "https://www.dgpa.gov.tw/FileConversion?filename=dgpa/files/202506/a52331bd-a189-466b-b0f0-cae3062bbf74.csv&nfix=&name=115%e5%b9%b4%e4%b8%ad%e8%8f%af%e6%b0%91%e5%9c%8b%e6%94%bf%e5%ba%9c%e8%a1%8c%e6%94%bf%e6%a9%9f%e9%97%9c%e8%be%a6%e5%85%ac%e6%97%a5%e6%9b%86%e8%a1%a8.csv",
    2027: "https://www.dgpa.gov.tw/FileConversion?filename=dgpa/files/202607/f538b1ff-ba60-4c63-9477-10db8e6612d1.csv&nfix=&name=116%e5%b9%b4%e4%b8%ad%e8%8f%af%e6%b0%91%e5%9c%8b%e6%94%bf%e5%ba%9c%e8%a1%8c%e6%94%bf%e6%a9%9f%e9%97%9c%e8%be%a6%e5%85%ac%e6%97%a5%e6%9b%86%e8%a1%a8_utf8bom.csv",
}

def extract_calendar(year):
    url = calendar_url[year]
    size_limit = 10*1024*1024
    budget_second = 30
    return download(url, budget_second, size_limit)

def store_raw(body, year, conn):
    import hashlib
    sha_256 = hashlib.sha256(body).hexdigest()
    row = conn.execute(
        """
        insert into calendar(year,sha_256,source_url,body) values (%s,%s,%s,%s)
        on conflict do nothing returning id
        """,(year,sha_256,calendar_url[year],body)).fetchone()
    # 同一年、同一份內容（sha_256 一樣）已經存過：不重存，查回原本那一列的 id（排程定期重抓，檔案沒變是常態，不能當錯誤）
    if row is None:
        id = conn.execute("select id from calendar where year = %s and sha_256 = %s",(year,sha_256)).fetchone()[0]
    else:
        id = row[0]
    return id

def ingest_calendar(year,dsn=None,retry_count=0):
    date = Datetime.fromisoformat(year)
    date_taipei = date.astimezone(ZoneInfo("Asia/Taipei"))
    year = date_taipei.year
    if dsn is None:
        dsn = get_env_variable("YOUBIKE_DATABASE_URL")
    # 今年一定抓（calendar_url 沒有今年的話，extract_calendar 會 KeyError，DAG 紅燈）；明年 calendar_url 有才抓，網址還沒公布的月份就跳過
    years = [year]
    if year + 1 in calendar_url:
        years.append(year + 1)
    with psycopg.connect(dsn,autocommit = True) as conn:
        # 這一輪抓的每一年都算在同一筆執行紀錄；slot_time 用 DAG 傳進來的時間
        with record_run(conn, "calendar", date_taipei, retry_count) as run:
            for y in years:
                body = extract_calendar(y)
                raw_id = store_raw(body,y,conn)
                inserted, skipped = store_calendar_day(conn,raw_id)
                run.inserted += inserted
                run.skipped += skipped

def store_calendar_day(conn, raw_id):
    """ 回傳兩個數字：寫進去的天數、已經是最新所以沒寫的天數 """
    raw = conn.execute("select body,year from calendar where id= %s",(raw_id,)).fetchone()
    if raw is None:
        raise ValueError(f"找不到 id={raw_id} 的 calendar 原始資料")
    body,year = raw
    # utf-8-sig 會去掉檔案開頭的 BOM，第一個欄名才會是「西元日期」；每一列變成 {"西元日期": ..., "星期": ..., "是否放假": ..., "備註": ...}
    rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig"))))
    # 整份先過模型：任何一列不合格就丟例外，一列都不存
    r = Office_Calendar(year=year, days=rows)
    # 整份在同一個交易：中途出錯就全部不存；同一天已經有了，只有這次的 raw_id 比較新（官方修訂版）才更新
    inserted = 0
    skipped = 0
    with conn.transaction():
        for day in r.days:
            result = conn.execute(
            """
            INSERT INTO calendar_day (raw_id,local_date,is_day_off,note)
            VALUES (%s,%s,%s,%s)
            ON CONFLICT (local_date) DO UPDATE SET
            raw_id = excluded.raw_id,
            is_day_off = excluded.is_day_off,
            note = excluded.note,
            ingested_at = now()
            WHERE excluded.raw_id > calendar_day.raw_id
            """, (raw_id, day.local_date,day.is_day_off, day.note))
            if result.rowcount == 0:
                skipped += 1
            else:
                inserted += 1
    return inserted, skipped

if __name__ == "__main__":
    dsn = get_env_variable("YOUBIKE_TEST_DATABASE_URL")
    # 傳台北 2026 年的時間：今年抓 2026，calendar_url 有 2027，所以 2027 也一起抓
    ingest_calendar("2026-01-01 00:00:00+08:00",dsn)