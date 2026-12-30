import json
import uuid
from datetime import datetime, timedelta, timezone
import psycopg
import pytest
import src.extract.quarantine as quarantine
import src.extract.youbike as youbike
from src.extract.youbike import load_youbike

def build_station(sno, **change):
    row = {"sno": sno, "sna": f"測試站{sno}", "sarea": "大安區", "latitude": 25.03, "longitude": 121.54,
           "Quantity": 10, "available_rent_bikes": 4, "available_return_bikes": 6, "act": "1",
           "srcUpdateTime": "2026-12-16 15:00:00"}
    row.update(change)
    return row

# load_youbike 自己開連線、會 commit，看不到 test_conn 還沒 commit 的資料：
# raw 用另一條連線 commit 進去，測完在 finally 把這次寫的全部刪掉
@pytest.fixture
def insert_raw(test_dsn):
    created = []
    def insert(rows):
        
        batch_id = str(uuid.uuid4())
        # slot_time 也要每次不同（raw_bytes 的 slot_time 是唯一的）：從 2090 年起隨機挑一個 30 分鐘
        random_slot = uuid.uuid4().int % 1_000_000
        slot_time = datetime(2090, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=30 * random_slot)
        body = json.dumps(rows).encode()
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            result = conn.execute("INSERT INTO raw_bytes (body, batch_id, slot_time) VALUES (%s, %s, %s) RETURNING id",
                                  (body, batch_id, slot_time))
            inserted = result.fetchone()
        raw_id = inserted[0]
        created.append((raw_id, batch_id))
        return raw_id, batch_id
    try:
        yield insert
    finally:
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            for raw_id, batch_id in created:
                conn.execute("DELETE FROM ops.quarantine_records WHERE source = 'youbike' AND artifact_id = %s", (raw_id,))
                conn.execute("DELETE FROM response WHERE batch_id = %s", (batch_id,))
                conn.execute("DELETE FROM raw_bytes WHERE id = %s", (raw_id,))

def quarantined(conn, raw_id):
    """ 這份 raw 進 quarantine 的列，回傳 row_index 清單（由小到大） """
    result = conn.execute("SELECT row_index FROM ops.quarantine_records WHERE source = 'youbike' AND artifact_id = %s ORDER BY row_index", (raw_id,))
    records = result.fetchall()
    row_indexes = []
    for record in records:
        row_indexes.append(record[0])
    return row_indexes

def station_count(conn, batch_id, station_id):
    result = conn.execute("SELECT count(*) FROM response WHERE batch_id = %s AND station_id = %s", (batch_id, station_id))
    first_row = result.fetchone()
    return first_row[0]

def response_count(conn, batch_id):
    result = conn.execute("SELECT count(*) FROM response WHERE batch_id = %s", (batch_id,))
    first_row = result.fetchone()
    return first_row[0]

def raw_count(conn, raw_id):
    result = conn.execute("SELECT count(*) FROM raw_bytes WHERE id = %s", (raw_id,))
    first_row = result.fetchone()
    return first_row[0]

# 三站裡中間那站壞掉：那站進 quarantine，另外兩站照寫（門檻調到 50%，1/3 不會整批擋）
@pytest.mark.parametrize("bad_row", [
    pytest.param(build_station("2", Quantity=-1), id="ValidationError-negative"),                                   # 模型擋
    pytest.param(build_station("2", srcUpdateTime="2026/12/16 15:00:00"), id="ValidationError-time-format"),     # 時間解析 ValueError
    pytest.param(build_station("2", srcUpdateTime="2026-12-16 15:00:00\x00"), id="ValidationError-time-nul"),    # 錯誤訊息裡有 \x00，要清理才存得進 text
    pytest.param(build_station("2", srcUpdateTime="0001-01-01 00:00:00"), id="ValidationError-time-overflow"),   # 換成 UTC 超出範圍 OverflowError
    pytest.param(build_station("2", Quantity=float("nan")), id="ValidationError-nan"),                           # 原文有 NaN，要清理才存得進 jsonb
    pytest.param(build_station("2", latitude=91), id="CheckViolation"),                                # DB CHECK 擋，savepoint 只回滾這一列
    pytest.param(build_station("2", sna="測試\x00站"), id="DataError"),                              # PostgreSQL text 存不了 \x00 → DataError
    pytest.param(build_station("2", sna="\ud800測試站"), id="ValidationError-surrogate"),                      # 孤立 surrogate 模型就擋；原文要清理才存得進 jsonb
    pytest.param(None, id="ValidationError-null-row"),                                                     # 元素是 null
    pytest.param("測試\x00站", id="ValidationError-string-row"),                                            # 元素是字串，原文有 \x00
])
def test_one_bad_row_goes_to_quarantine(test_conn, insert_raw, monkeypatch, bad_row):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    raw_id, batch_id = insert_raw([build_station("1"), bad_row, build_station("3")])
    assert load_youbike(batch_id) == (2, 0, 1)
    assert response_count(test_conn, batch_id) == 2
    assert quarantined(test_conn, raw_id) == [1]

def test_duplicate_station_all_rows_go_to_quarantine(test_conn, insert_raw, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    # 同站兩列都合格：不知道哪一列才對，兩列都進 quarantine，這站不寫
    raw_id, batch_id = insert_raw([build_station("1"), build_station("1", available_rent_bikes=5), build_station("2"), build_station("3")])
    assert load_youbike(batch_id) == (2, 0, 2)
    assert quarantined(test_conn, raw_id) == [0, 1]
    assert station_count(test_conn, batch_id, "1") == 0

def test_duplicate_with_invalid_copy_keeps_valid_row(test_conn, insert_raw, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    # 同站兩列、其中一列不合格：只比驗證過的列，不算重複；壞的那列進 quarantine，好的照寫
    raw_id, batch_id = insert_raw([build_station("1"), build_station("1", Quantity=-1), build_station("2"), build_station("3")])
    assert load_youbike(batch_id) == (3, 0, 1)
    assert quarantined(test_conn, raw_id) == [1]
    assert station_count(test_conn, batch_id, "1") == 1

def test_exactly_one_percent_bad_is_accepted(test_conn, insert_raw):
    rows = [build_station(str(i)) for i in range(100)]
    rows[0] = build_station("0", Quantity=-1)
    raw_id, batch_id = insert_raw(rows)
    assert load_youbike(batch_id) == (99, 0, 1)  # 1/100 剛好 1%，不算「超過」
    assert len(quarantined(test_conn, raw_id)) == 1

def test_over_one_percent_after_db_stops_whole_batch(test_conn, insert_raw):
    rows = [build_station(str(i)) for i in range(100)]
    rows[0] = build_station("0", Quantity=-1)  # 驗證時 1/100，還沒超過
    rows[1] = build_station("1", latitude=91)  # 寫入時 DB 再擋一列，2/100 超過
    raw_id, batch_id = insert_raw(rows)
    with pytest.raises(ValueError, match="2/100 rows bad"):
        load_youbike(batch_id)
    assert response_count(test_conn, batch_id) == 0        # 已經寫的 98 列一起回滾
    assert quarantined(test_conn, raw_id) == []              # 整批擋不寫 quarantine
    assert raw_count(test_conn, raw_id) == 1  # raw 還在，修好可以重播

def test_replay_does_not_duplicate_quarantine(test_conn, insert_raw, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    raw_id, batch_id = insert_raw([build_station("1"), build_station("2", latitude=91), build_station("3")])
    assert load_youbike(batch_id) == (2, 0, 1)
    assert load_youbike(batch_id) == (0, 2, 1)  # 重播：好的兩站跳過，壞的那列先刪舊紀錄再寫，還是一筆
    assert len(quarantined(test_conn, raw_id)) == 1

# extract_youbike 自己存 raw、寫 run_status：只給一個沒人用過的時段，測完把這個時段寫的全部刪掉
@pytest.fixture
def empty_slot(test_conn, test_dsn):  # test_conn 會先確認連的是測試庫
    random_slot = uuid.uuid4().int % 1_000_000
    slot_time = datetime(2090, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=30 * random_slot)
    try:
        yield slot_time
    finally:
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            # quarantine 要靠 raw_bytes 查 id，所以最先刪；response 參照 raw_bytes，所以 raw_bytes 最後刪
            conn.execute("DELETE FROM ops.quarantine_records WHERE source = 'youbike' AND artifact_id IN (SELECT id FROM raw_bytes WHERE slot_time = %s)", (slot_time,))
            conn.execute("DELETE FROM response WHERE slot_time = %s", (slot_time,))
            conn.execute("DELETE FROM run_status WHERE slot_time = %s", (slot_time,))
            conn.execute("DELETE FROM raw_bytes WHERE slot_time = %s", (slot_time,))

def test_run_status_counts_and_quarantine_run_id(test_conn, empty_slot, monkeypatch):
    monkeypatch.setattr(quarantine, "BAD_RATIO_LIMIT", 0.5)
    rows = [build_station("1"), build_station("2", Quantity=-1), build_station("3")]
    body = json.dumps(rows).encode()
    def fake_download(*args, **kwargs):
        return body
    monkeypatch.setattr(youbike, "download", fake_download)  # 不連網
    youbike.extract_youbike(slot_time=empty_slot)  # 第一次：下載、存 raw、寫入
    youbike.extract_youbike(slot_time=empty_slot)  # 第二次：raw 已經在，走重播

    result = test_conn.execute("SELECT run_id, inserted_count, skipped_count, rejected_count FROM run_status WHERE slot_time = %s ORDER BY started_at", (empty_slot,))
    first_run, second_run = result.fetchall()
    assert first_run[1:] == (2, 0, 1)
    assert second_run[1:] == (0, 2, 1)

    result = test_conn.execute("SELECT run_id FROM ops.quarantine_records WHERE source = 'youbike' AND artifact_id = (SELECT id FROM raw_bytes WHERE slot_time = %s)", (empty_slot,))
    assert result.fetchall() == [(second_run[0],)]

class DownloadTimeout(BaseException):
    """ 模擬任務逾時：Airflow 丟的是 BaseException，不是 Exception """

def test_timeout_is_recorded_as_failed(test_conn, empty_slot, monkeypatch):
    # 任務逾時丟的不是 Exception：紀錄也要改成 failed，不能停在 running
    def slow_download(*args, **kwargs):
        raise DownloadTimeout("too slow")
    monkeypatch.setattr(youbike, "download", slow_download)
    with pytest.raises(DownloadTimeout):
        youbike.extract_youbike(slot_time=empty_slot)
    result = test_conn.execute("SELECT status, error_code FROM run_status WHERE slot_time = %s", (empty_slot,))
    assert result.fetchall() == [("failed", "too slow")]

def test_lost_connection_still_raises_original_error(test_conn, empty_slot, monkeypatch):
    # 下載途中資料庫連線斷掉：failed 寫不進去，但外面要看到的是原本的錯誤，不是資料庫的連線錯誤
    slot_id = int(empty_slot.timestamp() // 60 // 30)  # extract_youbike 用這個數字拿 advisory lock，靠它找到那條連線
    def broken_download(*args, **kwargs):
        test_conn.execute("SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory' AND objid = %s", (slot_id,))
        raise RuntimeError("original error")
    monkeypatch.setattr(youbike, "download", broken_download)
    with pytest.raises(RuntimeError, match="original error"):
        youbike.extract_youbike(slot_time=empty_slot)
    result = test_conn.execute("SELECT status FROM run_status WHERE slot_time = %s", (empty_slot,))
    assert result.fetchall() == [("running",)]


def test_unknown_raw_commit_is_not_downloaded_again(test_conn, empty_slot, monkeypatch):
    # raw 已經存進資料庫，程式還不知道有沒有存成功，連線就斷了
    slot_id = int(empty_slot.timestamp() // 60 // 30)  # extract_youbike 用這個數字拿 advisory lock，靠它找到那條連線
    body = json.dumps([build_station("1")]).encode()
    downloads = []
    def fake_download(*args, **kwargs):
        downloads.append("download")
        return body
    monkeypatch.setattr(youbike, "download", fake_download)

    def connection_lost(*args):  # load_youbike 是存完 raw 的下一步，在這裡切斷連線
        test_conn.execute("SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory' AND objid = %s", (slot_id,))
        raise psycopg.OperationalError("connection lost")
    with monkeypatch.context() as broken:
        broken.setattr(youbike, "load_youbike", connection_lost)
        with pytest.raises(psycopg.OperationalError, match="connection lost"):
            youbike.extract_youbike(slot_time=empty_slot)
    raw = test_conn.execute("SELECT batch_id FROM raw_bytes WHERE slot_time = %s", (empty_slot,)).fetchall()
    assert len(raw) == 1
    batch_id = raw[0][0]
    assert response_count(test_conn, batch_id) == 0

    youbike.extract_youbike(slot_time=empty_slot)  # 重跑：用已經存下來的 raw，不再下載
    assert downloads == ["download"]
    assert response_count(test_conn, batch_id) == 1
    # 斷線那次的紀錄停在 running（連線沒了，寫不回去），重跑那次是 succeeded
    result = test_conn.execute("SELECT status FROM run_status WHERE slot_time = %s ORDER BY started_at", (empty_slot,))
    assert result.fetchall() == [("running",), ("succeeded",)]
