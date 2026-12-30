import psycopg
import pytest
from datetime import datetime, timezone
from src.run_status import close_stale_runs, record_run

# 測試用的來源名稱：正式程式不會用這個名字，清理時整個來源刪掉就好
SOURCE = "test_record_run"
SLOT_TIME = datetime(2099, 1, 1, tzinfo=timezone.utc)


class AirflowTimeout(BaseException):
    """ 模擬任務逾時：Airflow 丟的是 BaseException，不是 Exception """


@pytest.fixture
def run_conn(test_dsn, test_conn):  # test_conn 會先確認連的是測試庫
    # record_run 要 autocommit 的連線，跟 weather、calendar 呼叫時一樣
    with psycopg.connect(test_dsn, autocommit=True) as conn:
        conn.execute("delete from run_status where source = %s", (SOURCE,))
        yield conn
        conn.execute("delete from run_status where source = %s", (SOURCE,))


def only_run(conn):
    rows = conn.execute(
        "select status, error_code, finished_at, inserted_count from run_status where source = %s", (SOURCE,)).fetchall()
    assert len(rows) == 1
    return rows[0]


def test_failure_is_recorded_and_error_goes_out(run_conn):
    # 寫了 3 筆之後出錯：紀錄要改成 failed、留下錯誤文字和已經寫的筆數，外面拿到的還是原本那個錯誤
    error = AirflowTimeout("download broke")
    with pytest.raises(AirflowTimeout) as raised:
        with record_run(run_conn, SOURCE, SLOT_TIME, 0) as run:
            run.inserted = 3
            raise error
    assert raised.value is error
    status, error_code, finished_at, inserted_count = only_run(run_conn)
    assert status == "failed"
    assert error_code == "download broke"
    assert finished_at is not None
    assert inserted_count == 3


def test_lost_connection_still_raises_original_error(test_dsn, run_conn):
    # 連線在 with 裡面斷掉：failed 寫不進去，但外面要看到的是原本的錯誤，不是 psycopg 的連線錯誤
    with psycopg.connect(test_dsn, autocommit=True) as conn:
        with pytest.raises(RuntimeError, match="original error"):
            with record_run(conn, SOURCE, SLOT_TIME, 0):
                backend_pid = conn.info.backend_pid
                run_conn.execute("select pg_terminate_backend(%s)", (backend_pid,))
                raise RuntimeError("original error")
    status, error_code, finished_at, inserted_count = only_run(run_conn)
    assert status == "running"  # 連線斷了，failed 寫不進去，紀錄停在 running


def add_run(conn, status, started_hours_ago):
    """ 直接寫一筆開始於幾小時前的紀錄，回傳 run_id """
    run_id = conn.execute(
        """
        INSERT INTO run_status (run_id, source, slot_time, status, started_at)
        VALUES (gen_random_uuid(), %s, %s, %s, now() - make_interval(hours => %s))
        RETURNING run_id
        """, (SOURCE, SLOT_TIME, status, started_hours_ago)).fetchone()[0]
    return run_id


def run_by_id(conn, run_id):
    row = conn.execute(
        "select status, error_code, finished_at = started_at from run_status where run_id = %s", (run_id,)).fetchone()
    return row


def test_close_stale_runs(run_conn):
    killed = add_run(run_conn, "running", 3)        # 被砍掉、停在 running 的：要補成 failed
    still_running = add_run(run_conn, "running", 1)  # 還在 2 小時內：可能真的還在跑，不動
    old_success = add_run(run_conn, "succeeded", 3)  # 已經有結果的：不動
    close_stale_runs()
    assert run_by_id(run_conn, killed) == ("failed", "跑到一半中斷（自動補記）", True)
    assert run_by_id(run_conn, still_running) == ("running", None, None)
    assert run_by_id(run_conn, old_success)[0] == "succeeded"


def test_slow_run_finishing_after_close_is_succeeded(run_conn):
    # 跑超過 2 小時被補記成 failed、之後其實跑完了：紀錄要是 succeeded，不能留著「中斷」的原因
    with record_run(run_conn, SOURCE, SLOT_TIME, 0) as run:
        run_conn.execute("update run_status set started_at = now() - interval '3 hours' where run_id = %s", (run.run_id,))
        close_stale_runs()
        assert run_by_id(run_conn, run.run_id)[0] == "failed"
    status, error_code, _ = run_by_id(run_conn, run.run_id)
    assert status == "succeeded"
    assert error_code is None
