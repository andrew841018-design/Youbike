import json
import os
import subprocess
import pytest
from config import here

# DAG 要用 Airflow 的 Python（.venv-airflow，3.12）才載得進來，測試本身跑在 .venv（3.9）：
# 用子程序載入每個 DAG 檔，把要檢查的設定印成 JSON 帶回來。AIRFLOW_HOME 指到暫存資料夾，不碰正式的 metadata
DUMP_DAGS = r"""
import importlib.util
import inspect
import json
import sys
from pathlib import Path

dags = {}
for path in sorted(Path(sys.argv[1]).glob("*.py")):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    dag = module.dag
    tasks = {}
    for task_id, task in dag.task_dict.items():
        # Airflow 排隊時比的優先序：自己的 priority_weight 加上所有下游的
        queue_weight = task.priority_weight
        for downstream in task.get_flat_relatives(upstream=False):
            queue_weight = queue_weight + downstream.priority_weight
        info = {
            "upstream": sorted(task.upstream_task_ids),
            "trigger_rule": task.trigger_rule.value,  # TriggerRule 是列舉，取裡面的字串
            "max_active_tis_per_dag": task.max_active_tis_per_dag,
            "queue_weight": queue_weight,
        }
        callable_ = getattr(task, "python_callable", None)
        if callable_ is not None:
            info["op_kwargs"] = sorted(task.op_kwargs)
            info["parameters"] = sorted(inspect.signature(callable_).parameters)
        tasks[task_id] = info
    dags[dag.dag_id] = {"max_active_runs": dag.max_active_runs, "tasks": tasks}
print(json.dumps(dags))
"""


@pytest.fixture(scope="module")
def dags(tmp_path_factory):
    airflow_home = tmp_path_factory.mktemp("airflow_home")
    env = {**os.environ, "AIRFLOW_HOME": str(airflow_home), "AIRFLOW__CORE__LOAD_EXAMPLES": "False"}
    completed = subprocess.run([f"{here}/.venv-airflow/bin/python", "-c", DUMP_DAGS, f"{here}/dags"],
                               capture_output=True, text=True, env=env)
    assert completed.returncode == 0, completed.stderr[-3000:]
    lines = completed.stdout.splitlines()  # Airflow 可能先印別的訊息，JSON 在最後一行
    return json.loads(lines[-1])


def test_op_kwargs_match_function_parameters(dags):
    # Airflow 會把函式沒有的 op_kwargs 默默丟掉、不報錯：名字打錯時 retry_count、slot_time 就一直是預設值
    for dag_id, dag in dags.items():
        for task_id, task in dag["tasks"].items():
            if "op_kwargs" not in task:
                continue
            for name in task["op_kwargs"]:
                assert name in task["parameters"], f"{dag_id}.{task_id} 的 {name}"


def test_close_stale_runs_is_not_behind_freshness(dags):
    # 補記被砍掉的執行不接在新鮮度後面：資料太舊、新鮮度失敗時，它照樣要跑
    tasks = dags["youbike_freshness_dag"]["tasks"]
    assert tasks["close_stale_runs"]["upstream"] == []


def test_fetch_does_not_wait_for_previous_dbt(dags):
    # E23：前一輪的 dbt 還沒跑完，下一格的擷取也能開始；dbt 自己一次只跑一個
    realtime = dags["youbike_realtime_dag"]
    assert realtime["max_active_runs"] > 1
    assert realtime["tasks"]["dbt_build"]["max_active_tis_per_dag"] == 1
    assert realtime["tasks"]["scrape_youbike_realtime"]["max_active_tis_per_dag"] is None  # 擷取不能被這個限制擋住


def test_youbike_fetch_goes_first(dags):
    # 執行名額滿的時候，擷取要排在其他所有任務前面：即時資料過了 30 分鐘就抓不到
    fetch = dags["youbike_realtime_dag"]["tasks"]["scrape_youbike_realtime"]
    for dag_id, dag in dags.items():
        for task_id, task in dag["tasks"].items():
            if task_id == "scrape_youbike_realtime":
                continue
            assert fetch["queue_weight"] > task["queue_weight"], f"{dag_id}.{task_id}"
