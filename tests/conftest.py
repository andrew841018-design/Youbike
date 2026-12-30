from config import get_env_variable
import json
import pytest
import psycopg

@pytest.fixture(autouse=True)
def test_dsn(monkeypatch):
    """ 每個測試都把 YOUBIKE_DATABASE_URL 換成測試庫：忘了帶這個 fixture 的測試也不會連到正式庫 """
    dsn = get_env_variable("YOUBIKE_TEST_DATABASE_URL")
    if not dsn:
        raise RuntimeError("YOUBIKE_TEST_DATABASE_URL not found in .env")
    monkeypatch.setenv("YOUBIKE_DATABASE_URL", dsn)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    yield dsn

@pytest.fixture
def test_conn(test_dsn):
    with psycopg.connect(test_dsn) as conn:
        database = conn.execute("SELECT current_database()").fetchone()[0]
        if database != "youbike_test":
            raise RuntimeError("Database name is not youbike_test")
        try:
            yield conn
        finally:
            conn.rollback()

@pytest.fixture
def saved_batches(test_conn):
    """ 有兩個測試用固定的批次編號找 raw。平常的測試庫早就有這兩批；剛建好的空測試庫沒有，這裡補上。已經有的不會動 """
    station = {"sno": "00123", "sna": "A", "sarea": "fixture", "latitude": 25.03, "longitude": 121.56, "Quantity": 30,
               "available_rent_bikes": 7, "available_return_bikes": 20, "act": "1", "srcUpdateTime": "2026-09-29 00:30:00"}
    other_station = dict(station, sno="00456", sna="B")
    body = json.dumps([station, other_station]).encode("utf-8")
    batches = [
        ("17ed1a5b-d1fd-4830-8826-acba159d89fd", "2026-10-01 17:21+08"),
        ("a10a2ce6-b198-42fb-9cd6-2c0a629633f5", "2026-10-14 13:00+08"),
    ]
    for batch_id, slot_time in batches:
        test_conn.execute("INSERT INTO raw_bytes (body, batch_id, slot_time) VALUES (%s, %s, %s) ON CONFLICT (batch_id) DO NOTHING", (body, batch_id, slot_time))
    test_conn.commit()
