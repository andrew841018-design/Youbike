from datetime import datetime as DateTime,timezone
from airflow.sdk import DAG
import sys
from pathlib import Path
youbike_root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(youbike_root))
# 新鮮度檢查的輸出放自己的資料夾，不會跟其他 DAG 的 dbt 互相蓋掉
freshness_dir = youbike_root / "dbt" / "target" / "freshness"

from src.run_status import close_stale_runs
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
with DAG(
    dag_id="youbike_freshness_dag",
    schedule="20,50 * * * *",
    start_date=DateTime(2023, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
) as dag:
    BashOperator(
        task_id="dbt_fresh_bash",
        bash_command=(
            f"set -a; . {youbike_root}/.env; set +a; "
            f"{youbike_root}/.venv-dbt/bin/dbt source freshness --select source:weather.weather_observation source:youbike.response --target production "
            f"--project-dir {youbike_root}/dbt --profiles-dir {youbike_root}/dbt --target-path {freshness_dir}"
        )
    )
    # 每 30 分鐘順便把被砍掉、停在 running 的擷取紀錄補成 failed。不接在新鮮度後面：
    # 接在後面的話，資料太舊、新鮮度失敗時它就不會跑。它一兩秒就跑完，佔一個名額影響不大
    PythonOperator(
        task_id="close_stale_runs",
        python_callable=close_stale_runs,
    )
