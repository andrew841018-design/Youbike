import json
import subprocess
import uuid
import pytest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from config import here

# E23 之後擷取和 dbt 會同時跑：mart 算完之後、對帳開始之前，可能又有一格寫進 response。
# 在測試庫另開一個 schema 重演一次：假的 response 和 dbt 建出來的表都放在裡面，不碰測試庫原本的表
SCHEMA = "hourly_reconcile"
NOW = datetime.now(timezone.utc)


@pytest.fixture
def reconcile_schema(test_conn):
    test_conn.execute(f"drop schema if exists {SCHEMA} cascade")
    test_conn.execute(f"create schema {SCHEMA}")
    test_conn.execute(f"create table {SCHEMA}.response (like public.response including defaults)")
    test_conn.commit()  # dbt 用自己的連線，要 commit 才看得到
    yield test_conn
    test_conn.rollback()
    test_conn.execute(f"drop schema {SCHEMA} cascade")
    test_conn.commit()


@pytest.fixture
def profiles_dir(tmp_path):
    """ 跟專案同一份 profiles.yml，只把 main_test 的 schema 換掉：dbt 建的表才會放進上面那個 schema """
    profile = Path(f"{here}/dbt/profiles.yml").read_text(encoding="utf-8")
    assert profile.count("schema: dbt\n") == 1
    new_profile = profile.replace("schema: dbt\n", f"schema: {SCHEMA}\n")
    (tmp_path / "profiles.yml").write_text(new_profile, encoding="utf-8")
    return tmp_path


def run_dbt(profiles_dir, command, *names):
    """ 跑一個 dbt 指令，回傳 {名字: 結果} """
    full_command = [f"{here}/.venv-dbt/bin/dbt", command, "--select", *names, "--target", "main_test",
                    "--project-dir", f"{here}/dbt", "--profiles-dir", str(profiles_dir),
                    "--vars", f"{{test_schema: {SCHEMA}}}", "--target-path", str(profiles_dir / "target")]
    completed = subprocess.run(full_command, capture_output=True, text=True)
    result_file = profiles_dir / "target" / "run_results.json"
    assert result_file.exists(), completed.stdout[-2000:]
    results = {}
    for result in json.loads(result_file.read_text(encoding="utf-8"))["results"]:
        name = result["unique_id"].split(".")[2]
        results[name] = result
    return results


def add_sample(conn, loaded_at):
    """ 一站一格的 YouBike 資料；slot_time 取載入時間的那個小時 """
    slot_time = loaded_at.replace(minute=0, second=0, microsecond=0)
    conn.execute(f"""
        insert into {SCHEMA}.response (batch_id, station_id, station_name, station_area, latitude, longitude, quantity,
            available_rent_bikes, available_return_bikes, station_active, source_update_time, slot_time, ingested_at)
        values (%s, '1', '測試站', '大安區', 25.03, 121.54, 10, 4, 6, '1', %s, %s, %s)
        """, (str(uuid.uuid4()), slot_time, slot_time, loaded_at))
    conn.commit()


def test_new_slot_during_build_is_not_a_mismatch(reconcile_schema, profiles_dir):
    conn = reconcile_schema
    checks = ["mart_station_hourly_reconcile_last_2_days", "mart_station_hourly_reconcile_full"]
    add_sample(conn, NOW - timedelta(hours=30))
    add_sample(conn, NOW - timedelta(hours=3))
    built = run_dbt(profiles_dir, "run", "+mart_station_hourly")
    assert built["mart_station_hourly"]["status"] == "success"

    add_sample(conn, datetime.now(timezone.utc))  # mart 已經算完，下一格才寫進來
    results = run_dbt(profiles_dir, "test", *checks)
    for name in checks:
        assert results[name]["status"] == "pass", name

    # mart 真的少了資料：兩支都還是要抓得到。兩天對帳要看到 3 小時前和 30 小時前，全表對帳要看到 30 小時前
    conn.execute(f"delete from {SCHEMA}.mart_station_hourly")
    conn.commit()
    results = run_dbt(profiles_dir, "test", *checks)
    assert results["mart_station_hourly_reconcile_last_2_days"]["failures"] == 2
    assert results["mart_station_hourly_reconcile_full"]["failures"] == 1
