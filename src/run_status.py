import logging
import uuid
from contextlib import contextmanager
from types import SimpleNamespace

import psycopg

from config import get_env_variable

logger = logging.getLogger(__name__)


@contextmanager
def record_run(conn, source, slot_time, retry_count):
    """ 在 run_status 記一次執行：進來先寫 running，做完改成 succeeded，中途出錯改成 failed 再把原本的錯誤丟出去。
        with 裡面把筆數寫進 run.inserted、run.skipped、run.rejected。
        conn 要是 autocommit，也不要包在 conn.transaction() 裡：不然出錯時 running 和 failed 兩筆會一起回滾 """
    run = SimpleNamespace(run_id=str(uuid.uuid4()), inserted=0, skipped=0, rejected=0)
    conn.execute(
        "INSERT INTO run_status (run_id, source, slot_time, status, retry_count) VALUES (%s, %s, %s, 'running', %s)",
        (run.run_id, source, slot_time, int(retry_count)))
    try:
        yield run
    except BaseException as error:
        # 手動跑按 Ctrl-C、任務設了 execution_timeout 而逾時，丟的都不是 Exception，用 BaseException 才接得到。
        # 在 Airflow 網頁把任務標成失敗、或程序被直接砍掉，不會丟例外：紀錄會停在 running
        try:
            # 失敗之前已經寫進去的筆數也要記（例如日曆今年寫完、明年才失敗）
            conn.execute(
                """
                UPDATE run_status SET status = 'failed', finished_at = now(), duration = now() - started_at, error_code = %s,
                inserted_count = %s, skipped_count = %s, rejected_count = %s
                WHERE run_id = %s
                """, (str(error), run.inserted, run.skipped, run.rejected, run.run_id))
        except psycopg.Error:
            # 連線已經斷了，失敗紀錄寫不進去：只記 log，外面要看到的是原本的錯誤
            logger.exception("run_id=%s 的失敗紀錄寫不進 run_status", run.run_id)
        raise error
    # error_code 清成 NULL：跑太久被 close_stale_runs 補記成 failed、之後才跑完的，不會留下「成功＋中斷原因」
    conn.execute(
        """
        UPDATE run_status SET status = 'succeeded', error_code = NULL, finished_at = now(), duration = now() - started_at,
        inserted_count = %s, skipped_count = %s, rejected_count = %s
        WHERE run_id = %s
        """, (run.inserted, run.skipped, run.rejected, run.run_id))


def close_stale_runs():
    """ 補記被砍掉的執行：程序被直接砍掉（kill、記憶體不足、在 Airflow 網頁標成失敗）時，上面的 except 不會跑，紀錄會一直停在 running。
        開始超過 2 小時還是 running 的，一定已經不在跑了，改成 failed。
        finished_at 寫開始的時間、不寫現在：寫現在的話，很久以前的中斷會變成 last_runs.sql 裡「最近一次失敗」 """
    with psycopg.connect(get_env_variable("YOUBIKE_DATABASE_URL"), autocommit=True) as conn:
        conn.execute(
            """
            UPDATE run_status SET status = 'failed', error_code = '跑到一半中斷（自動補記）', finished_at = started_at
            WHERE status = 'running' AND started_at < now() - interval '2 hours'
            """)
